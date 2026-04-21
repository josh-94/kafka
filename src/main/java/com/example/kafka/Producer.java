// Producer.java
package com.example.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.Scanner;

public class Producer {
    private static final String BOOTSTRAP_SERVERS = "kafka:9092";
    
    // Los 3 tópicos disponibles
    private static final String TOPICO_ALUMNOS = "TOPICO_ALUMNOS";
    private static final String TOPICO_PROFESORES = "TOPICO_PROFESORES";
    private static final String TOPICO_DIRECTORES = "TOPICO_DIRECTORES";

    public static void main(String[] args) {
        // Configurar propiedades del productor
        Properties properties = new Properties();
        properties.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        properties.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        // Crear el productor
        KafkaProducer<String, String> producer = new KafkaProducer<>(properties);

        // Enviar mensajes
        Scanner scanner = new Scanner(System.in);

        System.out.println("===== KAFKA PRODUCER DEMO =====");
        System.out.println("\nTópicos disponibles:");
        System.out.println("1. TOPICO_ALUMNOS");
        System.out.println("2. TOPICO_PROFESORES");
        System.out.println("3. TOPICO_DIRECTORES");
        
        System.out.print("\n¿A qué tópico deseas enviar mensajes? (1-3): ");
        String topicChoice = scanner.nextLine();
        
        String selectedTopic = selectTopic(topicChoice);
        
        if (selectedTopic == null) {
            System.out.println("Opción inválida. Saliendo...");
            producer.close();
            scanner.close();
            return;
        }
        
        System.out.println("\n✓ Has seleccionado: " + selectedTopic);
        System.out.println("Escribe mensajes para enviar (escribe 'exit' para salir):\n");

        String message;
        while (true) {
            System.out.print("> ");
            message = scanner.nextLine();

            if ("exit".equalsIgnoreCase(message)) {
                break;
            }

            // Crear el registro a enviar al tópico seleccionado
            ProducerRecord<String, String> record = new ProducerRecord<>(selectedTopic, message);

            // Enviar el mensaje
            producer.send(record, (metadata, exception) -> {
                if (exception == null) {
                    System.out.println("Mensaje enviado: " +
                            "Topic: " + metadata.topic() + ", " +
                            "Partition: " + metadata.partition() + ", " +
                            "Offset: " + metadata.offset() + ", " +
                            "Timestamp: " + metadata.timestamp());
                } else {
                    System.err.println("Error al enviar mensaje: " + exception.getMessage());
                }
            });

            // Forzar el envío
            producer.flush();
        }

        // Cerrar el productor
        producer.close();
        scanner.close();
        System.out.println("\n✓ Productor cerrado correctamente.");
    }
    
    // Método para seleccionar el tópico basado en la entrada del usuario
    private static String selectTopic(String choice) {
        switch(choice.trim()) {
            case "1":
                return "TOPICO_ALUMNOS";
            case "2":
                return "TOPICO_PROFESORES";
            case "3":
                return "TOPICO_DIRECTORES";
            default:
                return null;
        }
    }
}