package io.defy.cdc.controller;
import org.springframework.beans.factory.annotation.Value; import org.springframework.web.bind.annotation.*; import org.springframework.web.client.RestTemplate;
@RestController @RequestMapping("/api/flink") public class FlinkController { @Value("${flink.rest-url}") private String url; private final RestTemplate rest=new RestTemplate(); @GetMapping("/overview") public Object overview(){return rest.getForObject(url+"/overview",Object.class);} }
