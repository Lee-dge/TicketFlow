package ticket;

import java.util.UUID;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@Profile({"worker","demo"})
class Ledger {
    final JdbcTemplate db;
    Ledger(JdbcTemplate db) { this.db = db; }

    @Transactional
    public String reserve(long event, long buyer) {
        String id = UUID.randomUUID().toString();
        // Insert first so a retry can recover its receipt even after sellout.
        db.update("INSERT INTO orders(id,event_id,buyer,state) VALUES(?,?,?,'PENDING')", id,event,buyer);
        if (db.update("UPDATE events SET remaining=remaining-1 WHERE id=? AND remaining>0",event)==0)
            throw new SoldOut();
        db.update("INSERT INTO outbox(order_id) VALUES(?)", id);
        return id;
    }

    String previous(long event,long buyer) {
        return db.queryForObject("SELECT id FROM orders WHERE event_id=? AND buyer=?",String.class,event,buyer);
    }

    void confirm(String id) {
        db.update("UPDATE orders SET state='CONFIRMED',ticket_code=? WHERE id=? AND state='PENDING'",
                UUID.randomUUID().toString(),id);
    }

    static class SoldOut extends RuntimeException {}
}
