package com.example.cs2weapons.route;

import com.example.cs2weapons.mapper.WeaponMapper;
import com.example.cs2weapons.model.SkinItem;
import com.example.cs2weapons.model.source.SkinSource;
import com.example.cs2weapons.model.source.WeaponSource;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.camel.Exchange;
import org.apache.camel.builder.RouteBuilder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;

@Component
public class WeaponsRouteBuilder extends RouteBuilder {

    @Autowired
    private WeaponMapper weaponMapper;

    @Override
    public void configure() throws Exception {

        restConfiguration()
            .component("servlet")
            .bindingMode(org.apache.camel.model.rest.RestBindingMode.json)
            .enableCORS(true)
            .corsAllowCredentials(true)
            .corsHeaderProperty("Access-Control-Allow-Origin", "*")
            .corsHeaderProperty("Access-Control-Allow-Headers", "Origin, Accept, X-Requested-With, Content-Type, Access-Control-Request-Method, Access-Control-Request-Headers, Authorization")
            .corsHeaderProperty("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS");

        from("direct:getWeapons")
            .removeHeaders("*")
            .setHeader(Exchange.HTTP_METHOD, constant("GET"))
            .setHeader(Exchange.HTTP_PATH, constant(""))
            .setHeader(Exchange.HTTP_QUERY, constant(""))
            .to("https://raw.githubusercontent.com/ByMykel/CSGO-API/main/public/api/en/base_weapons.json?bridgeEndpoint=true&throwExceptionOnFailure=false")
            .convertBodyTo(String.class)
            .process(exchange -> {
                String body = exchange.getIn().getBody(String.class);
                if (body == null || body.isEmpty()) {
                    exchange.getIn().setBody(new ArrayList<>());
                    return;
                }
                ObjectMapper mapper = new ObjectMapper();
                JsonNode root = mapper.readTree(body);
                List<WeaponSource> sources = new ArrayList<>();
                
                if (root.isArray()) {
                    for (JsonNode node : root) {
                        String name = node.path("name").asText();
                        if (name != null && !name.isEmpty()) {
                            WeaponSource w = new WeaponSource();
                            w.setName(name);
                            sources.add(w);
                        }
                    }
                }
                
                sources.sort((a, b) -> a.getName().compareToIgnoreCase(b.getName()));

                List<String> weapons = weaponMapper.mapWeapons(sources);
                exchange.getIn().setBody(weapons);
                exchange.getIn().setHeader(Exchange.CONTENT_TYPE, "application/json");
            });

        from("direct:getSkinsByWeapon")
            .process(exchange -> {
                // Save weapon header before removing all headers
                String weaponName = exchange.getIn().getHeader("weapon", String.class);
                exchange.setProperty("weaponName", weaponName);
            })
            .removeHeaders("*")
            .setHeader(Exchange.HTTP_METHOD, constant("GET"))
            .setHeader(Exchange.HTTP_PATH, constant(""))
            .setHeader(Exchange.HTTP_QUERY, constant(""))
            .to("https://raw.githubusercontent.com/ByMykel/CSGO-API/main/public/api/en/skins.json?bridgeEndpoint=true&throwExceptionOnFailure=false")
            .convertBodyTo(String.class)
            .process(exchange -> {
                String weaponName = exchange.getProperty("weaponName", String.class);
                String body = exchange.getIn().getBody(String.class);
                if (body == null || body.isEmpty()) {
                    exchange.getIn().setBody(new ArrayList<>());
                    return;
                }
                ObjectMapper mapper = new ObjectMapper();
                JsonNode root = mapper.readTree(body);
                List<SkinSource> sources = new ArrayList<>();
                
                if (root.isArray()) {
                    for (JsonNode node : root) {
                        String weaponField = node.path("weapon").path("name").asText();
                        if (weaponField.equalsIgnoreCase(weaponName)) {
                            String skinName = node.path("pattern").path("name").asText();
                            String rarityName = node.path("rarity").path("name").asText("Other");
                            if (skinName != null && !skinName.isEmpty()) {
                                SkinSource s = new SkinSource();
                                s.setName(skinName);
                                s.setRarity(rarityName);
                                sources.add(s);
                            }
                        }
                    }
                }
                
                List<String> rarityOrder = java.util.Arrays.asList(
                    "Consumer Grade",
                    "Industrial Grade",
                    "Mil-Spec Grade",
                    "Restricted",
                    "Classified",
                    "Covert"
                );

                sources.sort((a, b) -> {
                    int indexA = rarityOrder.indexOf(a.getRarity());
                    int indexB = rarityOrder.indexOf(b.getRarity());
                    if (indexA == -1) indexA = 99;
                    if (indexB == -1) indexB = 99;

                    if (indexA != indexB) {
                        return Integer.compare(indexA, indexB);
                    }
                    return a.getName().compareToIgnoreCase(b.getName());
                });

                List<SkinItem> skins = weaponMapper.mapSkins(sources);
                exchange.getIn().setBody(skins);
                exchange.getIn().setHeader(Exchange.CONTENT_TYPE, "application/json");
            });
    }
}
