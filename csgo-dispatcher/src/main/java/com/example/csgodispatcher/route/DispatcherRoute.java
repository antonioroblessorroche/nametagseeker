package com.example.csgodispatcher.route;

import org.apache.camel.builder.RouteBuilder;
import org.springframework.stereotype.Component;
import org.apache.camel.Exchange;

@Component
public class DispatcherRoute extends RouteBuilder {
    @Override
    public void configure() throws Exception {
        restConfiguration()
            .component("servlet")
            .bindingMode(org.apache.camel.model.rest.RestBindingMode.json);

        rest("/api/search")
            .post()
            .to("direct:dispatchSearch");

        from("direct:dispatchSearch")
            .to("kafka:TOPIC_REQUESTS")
            .setHeader(Exchange.HTTP_RESPONSE_CODE, constant(202))
            .setBody(constant("{\"status\": \"Búsqueda encolada. Recibirás los resultados por Telegram.\"}"))
            .setHeader(Exchange.CONTENT_TYPE, constant("application/json"));

        from("kafka:TOPIC_RESULTS")
            .log("Procesando mensaje para Telegram...")
            .process(exchange -> {
                String body = exchange.getIn().getBody(String.class);
                String telegramText = body;
                if (body != null && body.trim().startsWith("{")) {
                    try {
                        com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
                        com.fasterxml.jackson.databind.JsonNode node = mapper.readTree(body);
                        
                        // Si tiene "progress" es un reporte intermedio
                        if (node.has("progress")) {
                            String weapon = node.path("weapon").asText().replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;");
                            String skin = node.path("skin").asText().replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;");
                            String progress = node.path("progress").asText().replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;");
                            int tagsCount = node.path("foundTags").size();
                            
                            StringBuilder sb = new StringBuilder("⏳ <b>Reporte de Progreso</b>\n");
                            sb.append("• Arma: " + weapon + "\n");
                            sb.append("• Skin: " + skin + "\n");
                            sb.append("• Estado: " + progress + "\n");
                            sb.append("• Nametags encontrados: " + tagsCount + "\n\n");
                            
                            if (tagsCount > 0) {
                                sb.append("<b>Últimos hallazgos:</b>\n");
                                com.fasterxml.jackson.databind.JsonNode tags = node.path("foundTags");
                                int startIdx = Math.max(0, tagsCount - 5);
                                for (int i = startIdx; i < tagsCount; i++) {
                                    sb.append(tags.get(i).asText()).append("\n");
                                }
                            }
                            telegramText = sb.toString();
                        } 
                        else if (node.has("weapon") && node.has("skin")) {
                            // Empty block
                        }
                    } catch (Exception e) {
                        telegramText = body;
                    }
                }
                
                log.info("Enviando mensaje a Telegram:\n" + telegramText);
                exchange.getMessage().setBody(telegramText);
            })
            .setHeader("CamelTelegramChatId", simple("{{telegram.chatId}}"))
            .setHeader("CamelTelegramParseMode", constant("HTML"))
            .to("telegram:bots")
            .log("Respuesta HTTP de Telegram: enviada");
    }
}
