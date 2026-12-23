package learning.saga;

import java.util.UUID;
import jakarta.validation.constraints.*;

/** Immutable message envelope: id deduplicates delivery; orderId is correlation and partition key. */
record Message(UUID id,UUID orderId,String type,String sku,int quantity,boolean decline) {
    static Message next(Message m,String type){return new Message(UUID.randomUUID(),m.orderId(),type,m.sku(),m.quantity(),m.decline());}
}
record NewOrder(@NotBlank @Pattern(regexp="[A-Z0-9-]{1,30}") String sku,@Min(1) @Max(20) int quantity,boolean decline){}
record OrderView(UUID id,String sku,int quantity,String status){}
