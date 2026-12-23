package learning.saga;

import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.http.*;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.http.converter.HttpMessageNotReadableException;

/** Expected domain failures carry safe messages; do not expose internal exceptions. */
final class ApiException extends RuntimeException {
    final HttpStatus status;
    ApiException(HttpStatus status,String message){super(message);this.status=status;}
    static ApiException bad(String message){return new ApiException(HttpStatus.BAD_REQUEST,message);}
    static ApiException missing(String message){return new ApiException(HttpStatus.NOT_FOUND,message);}
    static ApiException conflict(String message){return new ApiException(HttpStatus.CONFLICT,message);}
    static ApiException forbidden(String message){return new ApiException(HttpStatus.FORBIDDEN,message);}
}

@RestControllerAdvice
class ApiErrorHandler {
    record ErrorBody(String code,String message,Map<String,String> fieldErrors){}
    @ExceptionHandler(ApiException.class)
    ResponseEntity<ErrorBody> business(ApiException e){
        return ResponseEntity.status(e.status).body(new ErrorBody(e.status.name(),e.getMessage(),Map.of()));
    }
    @ExceptionHandler(MethodArgumentNotValidException.class)
    ResponseEntity<ErrorBody> validation(MethodArgumentNotValidException e){
        Map<String,String> fields=new LinkedHashMap<>();
        e.getBindingResult().getFieldErrors().forEach(f->fields.putIfAbsent(f.getField(),f.getDefaultMessage()));
        return ResponseEntity.badRequest().body(new ErrorBody("VALIDATION_FAILED","Check request fields.",fields));
    }
    @ExceptionHandler({HttpMessageNotReadableException.class,MethodArgumentTypeMismatchException.class})
    ResponseEntity<ErrorBody> invalid(Exception e){
        return ResponseEntity.badRequest().body(new ErrorBody("BAD_REQUEST","Invalid request.",Map.of()));
    }
}
