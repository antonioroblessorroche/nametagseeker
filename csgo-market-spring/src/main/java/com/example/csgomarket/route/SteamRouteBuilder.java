package com.example.csgomarket.route;

import com.example.csgomarket.model.UrlItem;
import com.example.csgomarket.model.UrlsResponse;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.camel.Exchange;
import org.apache.camel.builder.RouteBuilder;
import org.springframework.stereotype.Component;

import java.net.HttpURLConnection;
import java.net.URL;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import java.util.Map;
import java.util.HashMap;

import org.apache.camel.ProducerTemplate;
import org.springframework.beans.factory.annotation.Autowired;

@Component
public class SteamRouteBuilder extends RouteBuilder {

    @Autowired
    private ProducerTemplate producerTemplate;

    private static final List<String> STATES = Arrays.asList(
            "Factory New",
            "Minimal Wear",
            "Field-Tested",
            "Well-Worn",
            "Battle-Scarred"
    );

    public static final List<String> pausedTasks = new java.util.concurrent.CopyOnWriteArrayList<>();
    public static volatile boolean cancelCurrent = false;

    @Override
    public void configure() throws Exception {
        
        // Eliminamos el errorHandler global porque lo gestionamos manualmente.
        
        // Endpoint sincrónico para cargar la tabla de precios
        rest("/urls")
            .get()
            .to("direct:getUrls");

        from("direct:getUrls")
            .process(exchange -> {
                String weapon = exchange.getIn().getHeader("weapon", String.class);
                String skin = exchange.getIn().getHeader("skin", String.class);
                
                log.info("Buscando URLs para: {} | {}", weapon, skin);
                
                List<UrlItem> items = new ArrayList<>();
                ObjectMapper mapper = new ObjectMapper();

                for (String state : STATES) {
                    String fullName = weapon + " | " + skin + " (" + state + ")";
                    String encodedName = URLEncoder.encode(fullName, StandardCharsets.UTF_8).replace("+", "%20");
                    
                    String price = "N/A";
                    String volume = "0";

                    try {
                        String renderUrl = "https://steamcommunity.com/market/listings/730/" + encodedName + "/render/?start=0&count=1&currency=3";
                        int maxRetriesUrl = 3;
                        int retryCountUrl = 0;
                        boolean successUrl = false;

                        while (retryCountUrl < maxRetriesUrl && !successUrl) {
                            log.info("Llamando a Steam (Render): {}", renderUrl);
                            HttpURLConnection connPrice = (HttpURLConnection) new URL(renderUrl).openConnection();
                            connPrice.setRequestProperty("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36");
                            connPrice.setRequestProperty("Cookie", "bMarketOptOut=1");
                            
                            int code = connPrice.getResponseCode();
                            log.info("Steam response code: {}", code);
                            
                            if (code == 200) {
                                try {
                                    JsonNode rootPrice = mapper.readTree(connPrice.getInputStream());
                                    if (rootPrice.path("success").asBoolean(false)) {
                                        int totalCount = rootPrice.path("total_count").asInt(0);
                                        volume = String.valueOf(totalCount);
                                        
                                        if (totalCount > 0) {
                                            JsonNode listings = rootPrice.path("listinginfo");
                                            if (listings.isObject() && listings.size() > 0) {
                                                String firstKey = listings.fieldNames().next();
                                                JsonNode firstListing = listings.path(firstKey);
                                                double p = firstListing.path("converted_price").asDouble(0);
                                                double f = firstListing.path("converted_fee").asDouble(0);
                                                price = String.format("%.2f€", (p + f) / 100.0);
                                            }
                                        }
                                    }
                                    successUrl = true;
                                } catch (com.fasterxml.jackson.core.JsonParseException e) {
                                    log.warn("Steam devolvió HTML (posible Rate Limit encubierto).");
                                    code = 429;
                                }
                            }
                            
                            if (code == 429) {
                                retryCountUrl++;
                                log.warn("Rate limit (429) al obtener precio. Reintento {}/{}", retryCountUrl, maxRetriesUrl);
                                if (retryCountUrl < maxRetriesUrl) {
                                    Thread.sleep(4000); // Espera antes de reintentar
                                }
                            } else {
                                log.error("Error inesperado en Steam: {}", code);
                                break;
                            }
                        }
                    } catch (Exception e) {
                        log.error("Error scraping Steam for {}: {}", fullName, e.getMessage());
                    }

                    UrlItem item = new UrlItem();
                    item.setState(state);
                    item.setUrl("https://steamcommunity.com/market/listings/730/" + encodedName);
                    item.setPrice(price);
                    item.setVolume(volume);
                    items.add(item);
                    
                    try {
                        Thread.sleep(500); // Pausa fuerte para no saturar la API
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                UrlsResponse res = new UrlsResponse();
                res.setUrls(items);
                log.info("Retornando {} items", items.size());
                
                exchange.getMessage().setHeader("Content-Type", "application/json");
                
                String json = mapper.writeValueAsString(res);
                exchange.getMessage().setBody(json);
            });

        // Consumidor de Kafka para Telegram (Búsqueda Completa de Nametags)
        from("kafka:TOPIC_REQUESTS?maxPollIntervalMs=1800000&autoOffsetReset=earliest") 
            .process(exchange -> {
                String correlationId = exchange.getIn().getHeader("correlationId", String.class);
                if (correlationId == null) correlationId = java.util.UUID.randomUUID().toString().substring(0, 8);
                org.slf4j.MDC.put("correlationId", correlationId);
                exchange.setProperty("correlationId", correlationId);
            })
            .log("ID:[${exchangeProperty.correlationId}] - Mensaje recibido de Kafka: ${body}")
            .process(exchange -> {
                String correlationId = exchange.getProperty("correlationId", String.class);
                String body = exchange.getIn().getBody(String.class);
                log.info("ID:[{}] - Procesando escaneo...", correlationId);
                
                ObjectMapper mapper = new ObjectMapper();
                String weapon = "";
                String skin = "";
                int start = 0;
                int totalToScan = 0;
                List<String> foundTags = new ArrayList<>();

                try {
                    if (body.startsWith("{") && body.contains(":")) {
                        // Es JSON real
                        JsonNode inputNode = mapper.readTree(body);
                        weapon = inputNode.path("weapon").asText();
                        skin = inputNode.path("skin").asText();
                        start = inputNode.path("start").asInt(0);
                        totalToScan = inputNode.path("totalToScan").asInt(0);
                        if (inputNode.has("foundTags") && inputNode.path("foundTags").isArray()) {
                            for (JsonNode t : inputNode.path("foundTags")) {
                                foundTags.add(t.asText());
                            }
                        }
                    } else {
                        // Es formato Map.toString() {weapon=AK-47, skin=Safari Mesh...}
                        if (body.contains("weapon=")) {
                            weapon = body.split("weapon=")[1].split(",|}")[0].trim();
                        }
                        if (body.contains("skin=")) {
                            skin = body.split("skin=")[1].split(",|}")[0].trim();
                        }
                        if (body.contains("start=")) {
                            start = Integer.parseInt(body.split("start=")[1].split(",|}")[0].trim());
                        }
                        if (body.contains("totalToScan=")) {
                            totalToScan = Integer.parseInt(body.split("totalToScan=")[1].split(",|}")[0].trim());
                        }
                    }
                } catch (Exception e) {
                    log.error("Error parseando body: {}", e.getMessage());
                }

                if (weapon.isEmpty() || skin.isEmpty()) {
                    log.warn("Arma o skin no detectados. Abortando.");
                    return;
                }

                String fullName = weapon + " | " + skin;
                String encodedName = URLEncoder.encode(fullName, StandardCharsets.UTF_8).replace("+", "%20");
                
                int countPerRequest = 100;
                long startTime = System.currentTimeMillis();
                log.info("Iniciando escaneo: {} | Start: {} | Total: {}", fullName, start, totalToScan);

                // Primera llamada si no sabemos el total
                if (totalToScan == 0) {
                    String initialUrl = "https://steamcommunity.com/market/listings/730/" + encodedName + "/render/?query=&start=0&count=10&currency=3";
                    log.info("Obteniendo total desde: {}", initialUrl);
                    
                    int maxRetries = 3;
                    int retryCount = 0;
                    boolean success = false;
                    
                    while (retryCount < maxRetries && !success) {
                        HttpURLConnection firstConn = (HttpURLConnection) new URL(initialUrl).openConnection();
                        firstConn.setRequestProperty("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36");
                        firstConn.setRequestProperty("Cookie", "bMarketOptOut=1");
                        int responseCode = firstConn.getResponseCode();
                        
                        if (responseCode == 200) {
                            try {
                                JsonNode root = mapper.readTree(firstConn.getInputStream());
                                totalToScan = root.path("total_count").asInt(0);
                                log.info("Total detectado: {}", totalToScan);
                                success = true;
                            } catch (com.fasterxml.jackson.core.JsonParseException e) {
                                log.warn("Steam devolvió HTML en lugar de JSON (posible Rate Limit encubierto). Tratando como 429.");
                                responseCode = 429;
                            }
                        }
                        
                        if (responseCode == 429) {
                            retryCount++;
                            log.warn("Rate limit (429) al obtener total. Reintento {}/{}", retryCount, maxRetries);
                            if (retryCount < maxRetries) {
                                Thread.sleep(5000 * retryCount); // Espera incremental
                            } else {
                                StringBuilder errMsg = new StringBuilder("🛑 <b>Rate Limit de Steam Alcanzado</b>\n");
                                errMsg.append("• Arma: ").append(weapon.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")).append("\n");
                                errMsg.append("• Skin: ").append(skin.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")).append("\n");
                                errMsg.append("Se ha pausado temporalmente el escaneo para evitar baneos de IP. Presiona el botón 'Reanudar' en la web para continuar desde el bloque ").append(start).append(".");
                                producerTemplate.sendBody("kafka:TOPIC_RESULTS", errMsg.toString());
                                
                                throwRateLimit(weapon, skin, start, totalToScan, foundTags, exchange, mapper);
                                return;
                            }
                        } else if (!success) {
                            log.error("Error obteniendo total: {}", responseCode);
                            return;
                        }
                    }
                }

                if (totalToScan == 0) {
                    exchange.getMessage().setBody("No se han encontrado anuncios para " + fullName);
                    exchange.getMessage().setHeader("sendToSalida", true);
                    return;
                }

                // Bucle de escaneo
                while (start < totalToScan) {
                    if (cancelCurrent) {
                        log.info("Ejecución cancelada por el usuario.");
                        cancelCurrent = false;
                        return;
                    }
                    if (System.currentTimeMillis() - startTime > 1500000) { // 25 minutos
                         log.info("Tiempo maximo de procesamiento (25m) alcanzado. Reencolando para continuar...");
                         throwRateLimit(weapon, skin, start, totalToScan, foundTags, exchange, mapper);
                         return;
                    }

                    String scanUrl = "https://steamcommunity.com/market/listings/730/" + encodedName + "/render/?query=&start=" + start + "&count=" + countPerRequest + "&currency=3";
                    log.info("ID:[{}] - Escaneando bloque {}/{} de {}", correlationId, start, totalToScan, fullName);
                    
                    HttpURLConnection conn = (HttpURLConnection) new URL(scanUrl).openConnection();
                    conn.setRequestProperty("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36");
                    conn.setRequestProperty("Cookie", "bMarketOptOut=1");
                    
                    int responseCode = conn.getResponseCode();
                    if (responseCode == 200) {
                        try {
                            JsonNode node = mapper.readTree(conn.getInputStream());
                            JsonNode listings = node.path("listinginfo");
                            JsonNode assetsByApp = node.path("assets");

                            if (listings.isObject()) {
                            java.util.Iterator<Map.Entry<String, JsonNode>> it = listings.fields();
                            while (it.hasNext()) {
                                Map.Entry<String, JsonNode> entry = it.next();
                                JsonNode info = entry.getValue();
                                String assetId = info.path("asset").path("id").asText();
                                
                                JsonNode asset = null;
                                if (assetsByApp.isObject() && assetsByApp.size() > 0) {
                                    String appId = assetsByApp.fieldNames().next();
                                    JsonNode appAssets = assetsByApp.path(appId);
                                    if (appAssets.isObject() && appAssets.size() > 0) {
                                        String contextId = appAssets.fieldNames().next();
                                        asset = appAssets.path(contextId).path(assetId);
                                    }
                                }

                                    if (asset != null && !asset.isMissingNode()) {
                                        JsonNode properties = asset.path("asset_properties");
                                        String nametag = null;
                                        String floatVal = null;
                                        String pattern = null;
                                        String inspectPayload = null;
                                        String stickers = null;

                                        if (properties.isArray()) {
                                            for (JsonNode prop : properties) {
                                                int propId = prop.path("propertyid").asInt();
                                                if (propId == 5) {
                                                    nametag = prop.path("string_value").asText();
                                                } else if (propId == 2) {
                                                    floatVal = prop.path("float_value").asText();
                                                    if (floatVal.length() > 7) floatVal = floatVal.substring(0, 7);
                                                } else if (propId == 1) {
                                                    pattern = prop.path("int_value").asText();
                                                } else if (propId == 6) {
                                                    inspectPayload = prop.path("string_value").asText();
                                                }
                                            }
                                        }

                                        JsonNode descriptions = asset.path("descriptions");
                                        if (descriptions.isArray()) {
                                            for (JsonNode desc : descriptions) {
                                                String val = desc.path("value").asText();
                                                if (nametag == null && (val.toLowerCase().contains("name tag:") || val.toLowerCase().contains("etiqueta de nombre:"))) {
                                                    nametag = val.substring(val.indexOf(":") + 1).trim().replaceAll("^['\" ]+|['\" ]+$", "");
                                                }
                                                if (val.contains("<br>Sticker:")) {
                                                    int startSticker = val.indexOf("<br>Sticker:") + 12;
                                                    int endSticker = val.indexOf("</center>", startSticker);
                                                    if (endSticker != -1) {
                                                        stickers = val.substring(startSticker, endSticker).trim();
                                                        // Limpiar tags HTML extra si los hubiera
                                                        stickers = stickers.replaceAll("<[^>]*>", "");
                                                    } else {
                                                        stickers = val.substring(startSticker).trim().replaceAll("<[^>]*>", "");
                                                    }
                                                }
                                            }
                                        }

                                        if (nametag != null) {
                                            double p = info.path("converted_price").asDouble(0);
                                            double f = info.path("converted_fee").asDouble(0);
                                            int page = (start / 100) + 1;
                                            
                                            String safeNametag = nametag.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;");
                                            String safeStickers = stickers != null ? stickers.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;") : null;
                                            
                                            String resLine = "🏷️ <b>" + safeNametag + "</b> - " + String.format("%.2f€", (p + f) / 100.0) + " (Pag. " + page + ")";
                                            if (floatVal != null) resLine += "\n    • Float: " + floatVal;
                                            if (pattern != null) resLine += " | Patrón: " + pattern;
                                            if (safeStickers != null) resLine += "\n    • Stickers: " + safeStickers;
                                            if (inspectPayload != null) resLine += "\n    • Inspeccionar: steam://run/730//+csgo_econ_action_preview%20" + inspectPayload;
                                            resLine += "\n    • Enlace Steam: https://steamcommunity.com/market/listings/730/" + encodedName + "?filter=" + URLEncoder.encode(nametag, StandardCharsets.UTF_8).replace("+", "%20");
                                            
                                            foundTags.add(resLine);
                                        }
                                    }
                                }
                            }
                        } catch (com.fasterxml.jackson.core.JsonParseException e) {
                            log.warn("Steam devolvió HTML en lugar de JSON durante el escaneo (posible Rate Limit encubierto). Tratando como 429.");
                            responseCode = 429;
                        }
                    } 
                    
                    if (responseCode == 429) {
                        log.warn("Rate limit (429) en bloque {}. Pausando escaneo...", start);
                        
                        StringBuilder errMsg = new StringBuilder("🛑 *Rate Limit de Steam Alcanzado*\n");
                        errMsg.append("• Arma: " + weapon + "\n");
                        errMsg.append("• Skin: " + skin + "\n");
                        errMsg.append("Se ha pausado temporalmente el escaneo para evitar baneos de IP. Presiona el botón 'Reanudar' en la web para continuar desde el bloque " + start + ".");
                        producerTemplate.sendBody("kafka:TOPIC_RESULTS", errMsg.toString());
                        
                        throwRateLimit(weapon, skin, start, totalToScan, foundTags, exchange, mapper);
                        return;
                    }

                    start += countPerRequest;
                    
                    // Notificar progreso a SALIDA cada 50 bloques (5000 items) para mantener feedback
                    if (start > 0 && start % 5000 == 0) {
                        Map<String, Object> progress = new HashMap<>();
                        progress.put("weapon", weapon);
                        progress.put("skin", skin);
                        progress.put("progress", "Analizados " + start + " de " + totalToScan);
                        progress.put("foundTags", new ArrayList<>(foundTags));
                        
                        log.info("Enviando progreso intermedio: {}/{}", start, totalToScan);
                        producerTemplate.sendBody("kafka:TOPIC_RESULTS", mapper.writeValueAsString(progress));
                    }

                    int delayMs = totalToScan > 5000 ? 8000 : 4000;
                    Thread.sleep(delayMs); 
                }

                StringBuilder sb = new StringBuilder("📊 <b>Nametags para " + fullName.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;") + "</b>:\n");
                sb.append("Analizados " + start + " de " + totalToScan + " anuncios.\n\n");
                if (foundTags.isEmpty()) {
                    sb.append("No se encontró ninguna etiqueta.");
                } else {
                    for (String t : foundTags) {
                        if (sb.length() + t.length() > 3900) {
                            sb.append("\n...(demasiados resultados)");
                            break;
                        }
                        sb.append(t).append("\n");
                    }
                }
                exchange.getMessage().setBody(sb.toString());
                exchange.getMessage().setHeader("sendToSalida", true);
            })
            .choice()
                .when(header("sendToSalida").isEqualTo(true))
                    .to("kafka:TOPIC_RESULTS")
            .end();

        // Procesador de la cola DLQ: Guarda en memoria para reanudación manual
        from("kafka:TOPIC_ERRORS?maxPollIntervalMs=1800000")
            .log("Mensaje en DLQ: guardando tarea pausada en memoria para reanudación manual.")
            .process(exchange -> {
                pausedTasks.add(exchange.getIn().getBody(String.class));
            });

        // Endpoint REST para reanudar manualmente las tareas
        rest("/resume")
            .post()
            .to("direct:resume");

        from("direct:resume")
            .process(exchange -> {
                int count = pausedTasks.size();
                for (String task : pausedTasks) {
                    producerTemplate.sendBody("kafka:TOPIC_REQUESTS", task);
                }
                pausedTasks.clear();
                exchange.getMessage().setBody("{\"status\": \"Reanudadas " + count + " tareas.\"}");
                exchange.getMessage().setHeader(Exchange.CONTENT_TYPE, "application/json");
            });

        rest("/cancel")
            .post()
            .to("direct:cancel");

        from("direct:cancel")
            .process(exchange -> {
                cancelCurrent = true;
                exchange.getMessage().setBody("{\"status\": \"Cancelando ejecución actual...\"}");
                exchange.getMessage().setHeader(Exchange.CONTENT_TYPE, "application/json");
            });
    }

    private void throwRateLimit(String weapon, String skin, int start, int totalToScan, List<String> foundTags, Exchange exchange, ObjectMapper mapper) throws Exception {
        Map<String, Object> state = new HashMap<>();
        state.put("weapon", weapon);
        state.put("skin", skin);
        state.put("start", start);
        state.put("totalToScan", totalToScan);
        state.put("foundTags", foundTags);
        
        String jsonState = mapper.writeValueAsString(state);
        log.info("Lanzando a DLQ para persistir estado y esperar 5m: {}", jsonState);
        
        // Enviar manualmente al DLQ en lugar de lanzar una excepción, para evitar bloqueos
        producerTemplate.sendBody("kafka:TOPIC_ERRORS", jsonState);
        
        // Marcar la respuesta actual como descartada para que el consumidor no siga procesando
        exchange.setProperty(Exchange.ROUTE_STOP, Boolean.TRUE);
    }
}
