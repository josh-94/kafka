package com.example.kafka;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

public class WebProducer {
    private static final String BOOTSTRAP_SERVERS = "kafka:9092";
    private static final String TOPICO_ALUMNOS = "TOPICO_ALUMNOS";
    private static final String TOPICO_PROFESORES = "TOPICO_PROFESORES";
    private static final String TOPICO_DIRECTORES = "TOPICO_DIRECTORES";

    private static KafkaProducer<String, String> producer;

    public static void main(String[] args) throws IOException {
        Properties properties = new Properties();
        properties.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        properties.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producer = new KafkaProducer<>(properties);

        HttpServer server = HttpServer.create(new InetSocketAddress(8081), 0);
        server.createContext("/", new HomeHandler());
        server.createContext("/send", new SendHandler());
        server.setExecutor(null);
        server.start();

        System.out.println("Web producer running on http://localhost:8081");
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            if (producer != null) {
                producer.close();
            }
        }));
    }

    private static class HomeHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                sendHtml(exchange, 405, "<h3>Method not allowed</h3>");
                return;
            }

            String html = "<!DOCTYPE html>"
                    + "<html lang='es'><head><meta charset='UTF-8'><meta name='viewport' content='width=device-width, initial-scale=1.0'>"
                    + "<title>Kafka Web Producer</title>"
                    + "<style>"
                    + "body{font-family:Segoe UI,Arial,sans-serif;background:#f4f7fb;margin:0;padding:30px;}"
                    + ".card{max-width:700px;margin:0 auto;background:#fff;padding:24px;border-radius:12px;box-shadow:0 8px 24px rgba(0,0,0,.08);}"
                    + "h1{margin-top:0;color:#213547;}"
                    + "label{display:block;margin:12px 0 6px;color:#2c3e50;font-weight:600;}"
                    + "select,textarea,button{width:100%;padding:10px;border-radius:8px;border:1px solid #d7dde5;font-size:14px;}"
                    + "textarea{min-height:120px;resize:vertical;}"
                    + "button{margin-top:14px;background:#0d6efd;color:#fff;border:none;cursor:pointer;font-weight:700;}"
                    + "button:hover{background:#0b5ed7;}"
                    + "p{color:#52606d;}"
                    + "</style></head><body>"
                    + "<div class='card'><h1>Kafka Web Producer</h1>"
                    + "<p>Selecciona un topico y envia un mensaje a Kafka.</p>"
                    + "<form method='POST' action='/send'>"
                    + "<label for='topic'>Topico</label>"
                    + "<select id='topic' name='topic' required>"
                    + "<option value='TOPICO_ALUMNOS'>TOPICO_ALUMNOS</option>"
                    + "<option value='TOPICO_PROFESORES'>TOPICO_PROFESORES</option>"
                    + "<option value='TOPICO_DIRECTORES'>TOPICO_DIRECTORES</option>"
                    + "</select>"
                    + "<label for='message'>Mensaje</label>"
                    + "<textarea id='message' name='message' placeholder='Escribe tu mensaje' required></textarea>"
                    + "<button type='submit'>Enviar mensaje</button>"
                    + "</form></div></body></html>";

            sendHtml(exchange, 200, html);
        }
    }

    private static class SendHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                sendHtml(exchange, 405, "<h3>Method not allowed</h3>");
                return;
            }

            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            Map<String, String> formData = parseFormData(body);

            String topic = formData.getOrDefault("topic", "").trim();
            String message = formData.getOrDefault("message", "").trim();

            if (!isValidTopic(topic)) {
                sendHtml(exchange, 400, buildResultPage("Topico invalido", false));
                return;
            }

            if (message.isEmpty()) {
                sendHtml(exchange, 400, buildResultPage("El mensaje no puede estar vacio", false));
                return;
            }

            try {
                producer.send(new ProducerRecord<>(topic, message)).get();
                sendHtml(exchange, 200, buildResultPage("Mensaje enviado a " + topic, true));
            } catch (Exception e) {
                sendHtml(exchange, 500, buildResultPage("Error al enviar: " + e.getMessage(), false));
            }
        }

        private boolean isValidTopic(String topic) {
            return TOPICO_ALUMNOS.equals(topic)
                    || TOPICO_PROFESORES.equals(topic)
                    || TOPICO_DIRECTORES.equals(topic);
        }

        private Map<String, String> parseFormData(String body) {
            Map<String, String> result = new HashMap<>();
            if (body == null || body.isBlank()) {
                return result;
            }

            String[] pairs = body.split("&");
            for (String pair : pairs) {
                String[] kv = pair.split("=", 2);
                String key = urlDecode(kv[0]);
                String value = kv.length > 1 ? urlDecode(kv[1]) : "";
                result.put(key, value);
            }
            return result;
        }

        private String urlDecode(String value) {
            return URLDecoder.decode(value, StandardCharsets.UTF_8);
        }

        private String buildResultPage(String message, boolean ok) {
            String color = ok ? "#1f8b4c" : "#b42318";
            return "<!DOCTYPE html><html lang='es'><head><meta charset='UTF-8'><meta name='viewport' content='width=device-width, initial-scale=1.0'>"
                    + "<title>Resultado</title></head><body style='font-family:Segoe UI,Arial,sans-serif;background:#f4f7fb;padding:30px;'>"
                    + "<div style='max-width:700px;margin:0 auto;background:#fff;padding:24px;border-radius:12px;box-shadow:0 8px 24px rgba(0,0,0,.08);'>"
                    + "<h2 style='color:" + color + ";'>" + message + "</h2>"
                    + "<a href='/' style='display:inline-block;margin-top:12px;color:#0d6efd;text-decoration:none;'>Volver</a>"
                    + "</div></body></html>";
        }
    }

    private static void sendHtml(HttpExchange exchange, int statusCode, String html) throws IOException {
        byte[] response = html.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "text/html; charset=UTF-8");
        exchange.sendResponseHeaders(statusCode, response.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(response);
        }
    }
}
