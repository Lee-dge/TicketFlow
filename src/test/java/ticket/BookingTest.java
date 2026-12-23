package ticket;

import java.util.*;
import java.util.concurrent.*;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.web.server.ResponseStatusException;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("demo")
class BookingTest {
    @Autowired Gateway gateway;
    @Autowired Ledger ledger;
    @Autowired org.springframework.jdbc.core.JdbcTemplate db;

    @Test void concurrentBuyers() throws Exception {
        // Warm up Netty before the burst.
        gateway.buy(1,90001);
        var results=race(500,i -> i+1);
        assertEquals(100,results.stream().filter(Objects::nonNull).distinct().count());
        assertEquals(400,Collections.frequency(results,null));
        assertEquals(0,db.queryForObject("SELECT remaining FROM events WHERE id=2",Integer.class));
        assertEquals(100,db.queryForObject("SELECT COUNT(*) FROM orders WHERE event_id=2",Integer.class));
        for (int i=0;i<100 && confirmed()<100;i++) Thread.sleep(50);
        assertEquals(100,confirmed());
    }

    int confirmed() {
        return db.queryForObject("SELECT COUNT(*) FROM orders WHERE event_id=2 AND state='CONFIRMED'",Integer.class);
    }

    @Test void sameBuyer() throws Exception {
        var results=race(64,i -> 88888,1);
        assertFalse(results.contains(null));
        assertEquals(1,new HashSet<>(results).size());
        var id=results.getFirst();
        ledger.confirm(id);
        String code=gateway.status(UUID.fromString(id)).get("ticketCode");
        assertFalse(code.isBlank());
        ledger.confirm(id);
        assertEquals(code,gateway.status(UUID.fromString(id)).get("ticketCode"));
        assertEquals("CONFIRMED",gateway.status(UUID.fromString(id)).get("state"));
        assertEquals(1,db.queryForObject("SELECT COUNT(*) FROM orders WHERE buyer=88888",Integer.class));
    }

    @Test void failedReservationRollsBack() {
        assertThrows(Ledger.SoldOut.class,()->ledger.reserve(99,123));
        assertEquals(0,db.queryForObject("SELECT COUNT(*) FROM orders WHERE event_id=99",Integer.class));
    }

    List<String> race(int n,java.util.function.IntUnaryOperator buyer,long... event) throws Exception {
        try (var pool=Executors.newFixedThreadPool(32)) {
            var tasks=IntStream.range(0,n).mapToObj(i -> (Callable<String>) () -> {
                try {
                    return gateway.buy(event.length==0?2:event[0],buyer.applyAsInt(i)).getBody().get("orderId");
                } catch (ResponseStatusException e) {
                    if (e.getStatusCode().value()!=409) throw e;
                    return null;
                }
            }).toList();
            var ids=new ArrayList<String>();
            for (var f:pool.invokeAll(tasks)) ids.add(f.get());
            return ids;
        }
    }
}

