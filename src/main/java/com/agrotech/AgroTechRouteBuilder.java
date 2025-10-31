package com.agrotech;

import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.model.dataformat.JsonLibrary;
import java.util.Map;

public class AgroTechRouteBuilder extends RouteBuilder {

    @Override
    public void configure() {
        
        // =================================================================================================
        // INICIALIZACIÓN DE LA BASE DE DATOS (Necesario para Shared Database)
        // =================================================================================================
        String createTableSql = "CREATE TABLE IF NOT EXISTS lecturas (id_sensor VARCHAR(10), fecha TEXT, humedad DOUBLE, temperatura DOUBLE)";
        from("timer:init?repeatCount=1&delay=100")
            .routeId("db-initializer")
            .setBody(constant(createTableSql))
            .to("jdbc:dataSource")
            .log("[DB INIT] Tabla 'lecturas' verificada/creada para Base de Datos Compartida.");


        // =================================================================================================
        // PATRÓN 1: TRANSFERENCIA DE ARCHIVOS (File Transfer) - SensData -> AgroAnalyzer [cite: 12]
        // =================================================================================================
        
        // Lee el archivo sensores.csv, lo mueve a 'done' (Transferencia de Archivos)
        from("file:./?fileName=sensores.csv&move=done") 
            .routeId("sensdata-file-transfer")
        .unmarshal().csv()
        // Split para procesar cada registro y convertir a JSON [cite: 36]
        // Primero eliminamos la fila de cabecera (si existe) en un processor y luego spliteamos por body()
        .process(exchange -> {
            java.util.List<?> rows = exchange.getIn().getBody(java.util.List.class);
            if (rows != null && rows.size() > 1) {
                exchange.getIn().setBody(rows.subList(1, rows.size()));
            } else {
                exchange.getIn().setBody(java.util.Collections.emptyList());
            }
        })
        .split(body())
            .process(exchange -> {
                java.util.List<?> row = exchange.getIn().getBody(java.util.List.class);
                java.util.Map<String,Object> map = new java.util.HashMap<>();
                map.put("id_sensor", row.get(0));
                map.put("fecha", row.get(1));
                map.put("humedad", Double.parseDouble(String.valueOf(row.get(2))));
                map.put("temperatura", Double.parseDouble(String.valueOf(row.get(3))));
                // also set headers so existing logs that use headers still work
                exchange.getIn().setHeader("id_sensor", map.get("id_sensor"));
                exchange.getIn().setHeader("fecha", map.get("fecha"));
                exchange.getIn().setHeader("humedad", map.get("humedad"));
                exchange.getIn().setHeader("temperatura", map.get("temperatura"));
                exchange.getIn().setBody(map);
            })
            .marshal().json(JsonLibrary.Jackson) // Convierte los datos a JSON [cite: 36]
            .log("[FILE-TRANSFER] Datos CSV (\\${header.id_sensor}) convertidos a JSON para AgroAnalyzer: \\${body}")
            .to("direct:procesarLecturas") 
        .end();

        // =================================================================================================
        // PATRÓN 2: BASE DE DATOS COMPARTIDA (Shared Database) - AgroAnalyzer -> FieldControl [cite: 13]
        // =================================================================================================
        
        // Inserción (AgroAnalyzer): Guarda los datos procesados en la DB [cite: 40]
        from("direct:procesarLecturas")
            .routeId("agroanalyzer-shared-db-insert")
            .unmarshal().json(JsonLibrary.Jackson, Map.class)
            .process(exchange -> {
                // Construye la sentencia SQL para la inserción
                Map<String, Object> data = exchange.getIn().getBody(Map.class);
                String sql = String.format(
                    "INSERT INTO lecturas (id_sensor, fecha, humedad, temperatura) VALUES ('%s', '%s', %s, %s)",
                    data.get("id_sensor"), data.get("fecha"), data.get("humedad"), data.get("temperatura")
                );
                exchange.getIn().setBody(sql);
            })
            .to("jdbc:dataSource")
            .log("[SHARED-DB] Lectura procesada e insertada en DB compartida.");
            
        // =================================================================================================
        // PATRÓN 3: RPC SIMULADO (Remote Procedure Call) - FieldControl <-> AgroAnalyzer [cite: 14]
        // =================================================================================================

        // CLIENTE de prueba (Inicia la solicitud RPC, simula FieldControl)
        from("direct:iniciarRpc")
            .routeId("rpc-cliente-prueba")
            .setBody(constant("S001")) // Sensor de prueba
            .to("direct:solicitarLectura");

        // CLIENTE (FieldControl): Simula el cliente RPC según el documento original [cite: 50]
        from("direct:solicitarLectura")
            .routeId("rpc-cliente") // rpc-cliente [cite: 52]
            .setHeader("id_sensor", simple("${body}")) // setHeader id_sensor [cite: 53]
            .log("[CLIENTE] Solicitando lectura del sensor \\${header.id_sensor}") // log [cite: 54]
            // Llamada síncrona al servidor con timeout de 2000ms [cite: 55]
            .toD("direct:rpc.obtenerUltimo?timeout=2000") 
            .log("[CLIENTE] Respuesta recibida: \\${body}"); // log respuesta [cite: 56]


        // SERVIDOR (AgroAnalyzer): Simula el servidor RPC según el documento original [cite: 57]
        from("direct:rpc.obtenerUltimo") // direct:rpc.obtenerUltimo [cite: 58]
            .routeId("rpc-servidor") // rpc-servidor [cite: 59]
            .log("[SERVIDOR] Solicitud recibida para sensor \\${header.id_sensor}") // log 
            .bean(ServicioAnalitica.class, "getUltimoValor"); // Llama al Bean 
    }
}