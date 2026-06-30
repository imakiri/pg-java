package one.imakiri.pg;

import org.springframework.amqp.core.Queue;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.scheduling.annotation.EnableAsync;

// proxyTargetClass=true: Modulith's externalizer implements an interface; default JDK proxy
// hides its @ApplicationModuleListener externalize() method and breaks @EventListener processing.
@EnableAsync(proxyTargetClass = true)
@SpringBootApplication
public class PgApplication {

    public static void main(String[] args) {
        SpringApplication.run(PgApplication.class, args);
    }

    @Bean
    Queue helloQueue() {
        return new Queue("pg_java_hello");
    }

}
