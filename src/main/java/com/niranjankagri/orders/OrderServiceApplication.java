package com.niranjankagri.orders;

import com.niranjankagri.orders.events.DeadLetterTool;
import java.time.Clock;
import java.util.List;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.logging.LogLevel;
import org.springframework.boot.logging.LoggingSystem;
import org.springframework.context.annotation.Bean;
import org.springframework.scheduling.annotation.EnableScheduling;

/** The order service: the system under test of this repository. */
@SpringBootApplication
@EnableScheduling
public class OrderServiceApplication {

    /**
     * Starts the service; it needs PostgreSQL and Kafka (see TestOrderServiceApplication for a local run with
     * containers). With the arguments "dead-letters ..." it is a command-line tool instead, see DeadLetterTool.
     */
    public static void main(String[] args) {
        if (args.length > 0 && args[0].equals("dead-letters")) {
            // Without Spring Boot the Kafka client would log everything, down to DEBUG.
            LoggingSystem.get(OrderServiceApplication.class.getClassLoader())
                    .setLogLevel(LoggingSystem.ROOT_LOGGER_NAME, LogLevel.WARN);
            System.exit(DeadLetterTool.run(List.of(args).subList(1, args.length), System.out));
        }
        SpringApplication.run(OrderServiceApplication.class, args);
    }

    /** The time source, as a bean so a test could replace it with a fixed clock. */
    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }
}
