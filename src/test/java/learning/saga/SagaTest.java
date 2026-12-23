package learning.saga;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import java.util.UUID;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(properties={"app.publisher-enabled=false","spring.kafka.listener.auto-startup=false"})
class SagaTest {
    @Autowired SagaService service;
    @Autowired JdbcTemplate jdbc;
    @Test void duplicateEventsAndCompensation(){
        var order=service.create(new NewOrder("BOOK",2,true));
        var reserved=new Message(UUID.randomUUID(),order.id(),"RESERVED","BOOK",2,true);
        service.receive(reserved);service.receive(reserved);
        service.receive(Message.next(reserved,"RESERVED")); // New event ID but same stale transition.
        assertEquals("WAIT_PAYMENT",service.get(order.id()).status());
        assertEquals(2,jdbc.queryForObject("select count(*) from outbox where order_id=?",Integer.class,order.id()));
        service.receive(Message.next(reserved,"DECLINED"));
        assertEquals("WAIT_RELEASE",service.get(order.id()).status());
        service.receive(Message.next(reserved,"RELEASED"));
        assertEquals("CANCELLED",service.get(order.id()).status());
        // Prevent the unit/integration test's synthetic outbox commands from polluting the real smoke test.
        jdbc.update("delete from outbox where order_id=?",order.id());
    }
}
