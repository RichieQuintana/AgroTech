package com.agrotech;

import org.apache.camel.Header;

public class ServicioAnalitica {
    /**
     * Simula la búsqueda del último valor de un sensor (RPC Servidor)
     * Responde con la estructura JSON definida en el examen.
     */
    public String getUltimoValor(@Header("id_sensor") String id) {
        // Retorna el JSON de respuesta con el ID del sensor incrustado,
        // replicando la estructura de datos simulada del documento
        return String.format(
            "{\"id\":\"%s\",\"humedad\":48, \"temperatura\":26.7,\"fecha\":\"2025-05-22T10:30:00Z\"}",
            id
        );
    }
}