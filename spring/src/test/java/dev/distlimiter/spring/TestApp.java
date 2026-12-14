package dev.distlimiter.spring;

import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@SpringBootApplication
public class TestApp {

    @RestController
    static class HelloController {
        @GetMapping("/hello")
        String hello() {
            return "hi";
        }

        @GetMapping("/health")
        String health() {
            return "ok";
        }
    }
}
