package ticket;

import io.grpc.*;
import io.grpc.stub.StreamObserver;
import jakarta.annotation.*;
import java.io.IOException;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Component;
import org.slf4j.*;

@Component
@Profile({"worker","demo"})
class InventoryServer extends InventoryGrpc.InventoryImplBase {
    private static final Logger log = LoggerFactory.getLogger(InventoryServer.class);
    private final Ledger ledger;
    private Server server;
    InventoryServer(Ledger ledger) { this.ledger = ledger; }

    @PostConstruct void start() throws IOException {
        server = ServerBuilder.forPort(9090).addService(this).build().start();
    }
    @PreDestroy void stop() { server.shutdownNow(); }

    @Override public void reserve(Claim c, StreamObserver<Receipt> observer) {
        if (c.getEvent()<1 || c.getBuyer()<1) {
            observer.onError(Status.INVALID_ARGUMENT.asRuntimeException());
            return;
        }
        try {
            String id;
            try {
                id = ledger.reserve(c.getEvent(), c.getBuyer());
            } catch (DuplicateKeyException duplicate) {
                // The failed transaction has rolled back before this read.
                id = ledger.previous(c.getEvent(), c.getBuyer());
            }
            observer.onNext(Receipt.newBuilder().setId(id).build());
            observer.onCompleted();
        } catch (Ledger.SoldOut e) {
            observer.onError(Status.FAILED_PRECONDITION.asRuntimeException());
        } catch (RuntimeException e) {
            log.warn("Reservation failed", e);
            observer.onError(Status.UNAVAILABLE.asRuntimeException());
        }
    }
}
