package learning.saga;

import java.util.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

/** Local transactions are the consistency boundaries. No transaction spans service databases/Kafka. */
@Service
class SagaService {
    private final JdbcTemplate jdbc;
    private final JsonMapper json=JsonMapper.builder().build();
    private final String role;
    SagaService(JdbcTemplate jdbc,@Value("${app.role}") String role){this.jdbc=jdbc;this.role=role;}

    @Transactional
    public OrderView create(NewOrder request){
        if(!role.equals("orders"))throw ApiException.forbidden("Only orders can create orders");
        UUID order=UUID.randomUUID();
        jdbc.update("insert into orders values(?,?,?,?,?)",order,request.sku(),request.quantity(),request.decline(),"WAIT_INVENTORY");
        // Save the first command in the SAME DB transaction as the order.
        enqueue("saga-inventory",new Message(UUID.randomUUID(),order,"RESERVE",request.sku(),request.quantity(),request.decline()));
        return get(order);
    }
    OrderView get(UUID id){
        return jdbc.query("select id,sku,quantity,status from orders where id=?",(rs,n)->new OrderView(rs.getObject(1,UUID.class),rs.getString(2),rs.getInt(3),rs.getString(4)),id)
            .stream().findFirst().orElseThrow(()->ApiException.missing("Order not found"));
    }
    void enqueue(String topic,Message message){
        jdbc.update("insert into outbox(id,topic,order_id,payload) values(?,?,?,?)",message.id(),topic,message.orderId(),json.writeValueAsString(message));
    }

    @Transactional
    public void receive(Message message){
        // Unique inbox ID and business changes commit together. A broker redelivery is therefore safe.
        int fresh=jdbc.update("insert into inbox values(?) on conflict do nothing",message.id());
        if(fresh==0)return;
        switch(role){
            case "orders" -> advance(message);
            case "inventory" -> inventory(message);
            case "payments" -> payment(message);
            case "shipping" -> shipping(message);
            default -> throw new IllegalStateException("Unknown service role");
        }
    }
    boolean transition(UUID order,String expected,String next){
        // Compare-and-set transition ignores stale/out-of-order events; concurrent workers cannot advance twice.
        return jdbc.update("update orders set status=? where id=? and status=?",next,order,expected)==1;
    }
    void advance(Message m){
        // TODO: Model allowed transitions; enqueue the next command only if the guarded update succeeded.
        throw new UnsupportedOperationException("TODO implementation");
    }
    void inventory(Message m){
        // TODO: Reserve stock atomically; compensate RELEASE and emit appropriate events.
        throw new UnsupportedOperationException("TODO implementation");
    }
    void payment(Message m){
        if(!m.type().equals("CHARGE"))throw new IllegalArgumentException("Unexpected payment command");
        // SIMULATED payment. Decline is controlled by the synthetic order request, not random behavior.
        jdbc.update("insert into payment values(?,?) on conflict do nothing",m.orderId(),!m.decline());
        boolean approved=Boolean.TRUE.equals(jdbc.queryForObject("select approved from payment where order_id=?",Boolean.class,m.orderId()));
        enqueue("saga-events",Message.next(m,approved?"PAID":"DECLINED"));
    }
    void shipping(Message m){
        if(!m.type().equals("SHIP"))throw new IllegalArgumentException("Unexpected shipping command");
        jdbc.update("insert into shipment values(?) on conflict do nothing",m.orderId());
        enqueue("saga-events",Message.next(m,"SHIPPED"));
    }
}
