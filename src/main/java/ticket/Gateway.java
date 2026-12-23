package ticket;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.LongAdder;
import io.grpc.*;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.env.Environment;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.http.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@Profile({"gateway","demo"})
public class Gateway {
    private final ManagedChannel channel;
    private final InventoryGrpc.InventoryBlockingStub stub;
    private final JdbcTemplate db;
    private final StringRedisTemplate redis;
    private final boolean live;
    private final boolean cache;
    private final DefaultRedisScript<Long> limit = new DefaultRedisScript<>();
    private final Semaphore slots = new Semaphore(96);
    private final Object[] stripes = new Object[64];
    private final LongAdder reads = new LongAdder();

    Gateway(JdbcTemplate db, StringRedisTemplate redis, Environment env,
            @Value("${inventory.host:localhost}") String host,
            @Value("${catalog.cache:true}") boolean cache) {
        this.db=db;
        this.redis=redis;
        this.live=env.matchesProfiles("gateway");
        this.cache=cache && live;
        channel=ManagedChannelBuilder.forAddress(host,9090).usePlaintext().build();
        stub=InventoryGrpc.newBlockingStub(channel);
        Arrays.setAll(stripes,i -> new Object());
        limit.setLocation(new ClassPathResource("limit.lua"));
        limit.setResultType(Long.class);
    }

    @PreDestroy void close() { channel.shutdownNow(); }

    @GetMapping("/events/{event}")
    Map<String,Object> detail(@PathVariable long event) {
        String name=null;
        if (event>0) {
            try {
                name=cache ? cached(event) : lookup(event);
            } catch (org.springframework.dao.DataAccessResourceFailureException ex) {
                name=lookup(event);
            }
        }
        if (name==null || name.isEmpty()) throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        return Map.of("title",name,"event",event);
    }

    private String cached(long event) {
        String key="catalog:"+event;
        String v=redis.opsForValue().get(key);
        if (v!=null) return v;
        synchronized (stripes[Long.hashCode(event)&63]) {
            v=redis.opsForValue().get(key);
            if (v==null) {
                v=lookup(event);
                int seconds=v.isEmpty()?10:300+ThreadLocalRandom.current().nextInt(60);
                redis.opsForValue().set(key,v,Duration.ofSeconds(seconds));
            }
            return v;
        }
    }

    private String lookup(long event) {
        reads.increment();
        return db.query("SELECT title FROM events WHERE id=?",rs -> {
            return rs.next()?rs.getString(1):"";
        },event);
    }

    @GetMapping("/stats")
    Map<String,Long> stats() { return Map.of("catalogSqlReads",reads.sum()); }

    @PostMapping("/events/{event}/orders")
    ResponseEntity<Map<String,String>> buy(@PathVariable long event,@RequestParam long buyer) {
        if (buyer<=0 || event<=0) throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        if (!slots.tryAcquire()) throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS);
        try {
            if (live && redis.execute(limit,List.of("rate:"+buyer))>5)
                throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS);
            var claim=Claim.newBuilder().setEvent(event).setBuyer(buyer).build();
            var receipt=stub.withDeadlineAfter(2,TimeUnit.SECONDS).reserve(claim);
            return ResponseEntity.accepted().body(Map.of("orderId",receipt.getId()));
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode()==Status.Code.FAILED_PRECONDITION)
                throw new ResponseStatusException(HttpStatus.CONFLICT,"Sold out or unknown event");
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE,"Retry with same buyer");
        } finally { slots.release(); }
    }

    @GetMapping("/orders/{id}")
    Map<String,String> status(@PathVariable UUID id) {
        var states=db.query("SELECT state,ticket_code FROM orders WHERE id=?", (rs,row) ->
                Map.of("orderId",id.toString(),"state",rs.getString(1),
                       "ticketCode",Objects.toString(rs.getString(2),"")),id.toString());
        if (states.isEmpty()) throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        return states.getFirst();
    }

    @ExceptionHandler(org.springframework.dao.DataAccessException.class)
    @ResponseStatus(HttpStatus.SERVICE_UNAVAILABLE)
    Map<String,String> unavailable() { return Map.of("error","Storage unavailable"); }
}
