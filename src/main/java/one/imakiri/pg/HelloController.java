package one.imakiri.pg;

import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class HelloController {

    private final JdbcTemplate jdbc;
    private final RabbitTemplate rabbit;

    public HelloController(JdbcTemplate jdbc, RabbitTemplate rabbit) {
        this.jdbc = jdbc;
        this.rabbit = rabbit;
    }

    @GetMapping("/hello")
    public String hello(@RequestHeader(value = "User-Agent", required = false) String userAgent) {
        jdbc.update("INSERT INTO pgjava.hello (user_agent) VALUES (?)", userAgent);
        rabbit.convertAndSend("pg_java_hello", userAgent == null ? "" : userAgent);
        return "hello " + userAgent;
    }

}
