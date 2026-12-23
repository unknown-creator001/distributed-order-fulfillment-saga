package learning.saga;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.*;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

@Configuration
class Topics {
    // One partition per topic makes the teaching lab easy to observe; production partitions by order ID.
    @Bean NewTopic inventoryTopic(){return topic("saga-inventory");}
    @Bean NewTopic paymentTopic(){return topic("saga-payment");}
    @Bean NewTopic shippingTopic(){return topic("saga-shipping");}
    @Bean NewTopic eventTopic(){return topic("saga-events");}
    private NewTopic topic(String name){return TopicBuilder.name(name).partitions(1).replicas(1).build();}
}
@Component
class Messaging {
    private record Pending(UUID id,String topic,String key,String payload){}
    private final JdbcTemplate jdbc;
    private final KafkaTemplate<String,String> kafka;
    private final SagaService service;
    private final JsonMapper json=JsonMapper.builder().build();
    private final boolean enabled;
    private final org.slf4j.Logger log=org.slf4j.LoggerFactory.getLogger(Messaging.class);
    Messaging(JdbcTemplate jdbc,KafkaTemplate<String,String> kafka,SagaService service,@Value("${app.publisher-enabled}") boolean enabled){
        this.jdbc=jdbc;this.kafka=kafka;this.service=service;this.enabled=enabled;
    }
    @KafkaListener(topics="${app.command-topic}")
    void consume(String payload){
        // Listener returns only after receive's database transaction commits. Kafka offsets commit afterward.
        service.receive(json.readValue(payload,Message.class));
    }
    @Scheduled(fixedDelay=500)
    void publish(){
        if(!enabled)return;
        List<Pending> pending=jdbc.query("select id,topic,order_id,payload from outbox where not published order by created_at,id limit 25",
            (rs,i)->new Pending(rs.getObject(1,UUID.class),rs.getString(2),rs.getString(3),rs.getString(4)));
        for(Pending item:pending){
            try{
                // Mark sent ONLY after broker acknowledgment. A crash in between causes a duplicate, not loss.
                kafka.send(item.topic(),item.key(),item.payload()).get(5,TimeUnit.SECONDS);
                jdbc.update("update outbox set published=true where id=?",item.id());
            }catch(InterruptedException e){Thread.currentThread().interrupt();return;}
            catch(Exception e){log.warn("Outbox delivery delayed; will retry id={}",item.id());return;}
        }
    }
}
