package learning.saga;
import java.util.UUID;
import jakarta.validation.Valid;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.*;
import org.springframework.http.HttpStatus;
@RestController @RequestMapping("/orders")
@ConditionalOnProperty(name="app.role",havingValue="orders",matchIfMissing=true)
class OrderController {
    private final SagaService service;
    OrderController(SagaService service){this.service=service;}
    @PostMapping @ResponseStatus(HttpStatus.ACCEPTED)
    OrderView create(@Valid @RequestBody NewOrder request){return service.create(request);}
    @GetMapping("/{id}") OrderView get(@PathVariable UUID id){return service.get(id);}
}
