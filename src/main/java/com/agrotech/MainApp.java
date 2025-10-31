package com.agrotech;

import org.apache.camel.CamelContext;
import org.apache.camel.main.Main;
import org.apache.camel.ProducerTemplate;
import org.h2.jdbcx.JdbcDataSource;

import javax.sql.DataSource;

public class MainApp {

    public static void main(String... args) throws Exception {
        Main main = new Main();

        // 1. Configuración del DataSource H2 (Shared Database)
        JdbcDataSource ds = new JdbcDataSource();
        // Conexión a un archivo de DB: "./database/agrotechdb". DB_CLOSE_DELAY=-1 mantiene la DB.
        ds.setURL("jdbc:h2:file:./database/agrotechdb;DB_CLOSE_DELAY=-1");
        ds.setUser("sa");
        ds.setPassword("sa");

        // Registrar el DataSource en el contexto de Camel
        main.bind("dataSource", ds);

        // 2. Agregar el RouteBuilder
        // Las rutas se agregarán al CamelContext después de iniciar Main.

        // 3. Iniciar la aplicación en segundo plano
        main.start();

        // Añadir rutas al CamelContext ahora que Main está iniciado
        CamelContext camelContext = main.getCamelContext();
        camelContext.addRoutes(new AgroTechRouteBuilder());

        // 4. Iniciar la prueba de RPC (FieldControl)
        // Se espera un momento para asegurar que CamelContext y las rutas estén cargadas.
        Thread.sleep(3000);
        ProducerTemplate producerTemplate = camelContext.createProducerTemplate();
        
        System.out.println("===================================================================");
        System.out.println("[INICIO] Iniciando prueba de RPC (FieldControl -> AgroAnalyzer)...");
        System.out.println("===================================================================");
        
        // Simulación de la llamada RPC con el ID del sensor "S001"
        producerTemplate.sendBody("direct:iniciarRpc", "S001");
        
        System.out.println("===================================================================");
        System.out.println("[FIN] Prueba de RPC finalizada. Deje la aplicación corriendo para File Transfer.");
        System.out.println("===================================================================");
        
        // 5. Mantener la aplicación en ejecución para File Transfer
        main.run(); 
    }
}