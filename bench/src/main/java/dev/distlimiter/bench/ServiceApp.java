package dev.distlimiter.bench;

import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.List;

/** A minimal Spring Boot service with one cheap endpoint, used to measure what the rate-limit filter adds (S14). */
@SpringBootApplication
public class ServiceApp {

    @RestController
    static class Hello {
        @GetMapping("/hello")
        String hello() {
            return "hi";
        }
    }

    /** Starts the app on a free port with the given extra properties (each "key=value"). */
    static ConfigurableApplicationContext start(String... properties) {
        List<String> props = new ArrayList<>(List.of("server.port=0", "spring.main.banner-mode=off", "logging.level.root=WARN",
                "server.tomcat.threads.max=200", "spring.main.web-application-type=servlet"));
        props.addAll(List.of(properties));
        return new SpringApplicationBuilder(ServiceApp.class).properties(props.toArray(new String[0])).run();
    }

    static int port(ConfigurableApplicationContext ctx) {
        return ((ServletWebServerApplicationContext) ctx).getWebServer().getPort();
    }
}
