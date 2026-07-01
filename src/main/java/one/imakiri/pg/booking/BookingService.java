package one.imakiri.pg.booking;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Service
class BookingService {

    // Upper bound on hold retries: a retry only happens when a concurrent hold grabbed the same
    // seat, so contention (not seat count) bounds it. Generous headroom.
    private static final int HOLD_ATTEMPTS = 64;

    private final BookingRepository repo;

    BookingService(BookingRepository repo) {
        this.repo = repo;
    }

    Dtos.InventoryResponse createInventory() {
        return new Dtos.InventoryResponse(repo.createInventory());
    }

    Dtos.AvailabilityResponse availability(UUID inventoryId) {
        requireInventory(inventoryId);
        return new Dtos.AvailabilityResponse(inventoryId, repo.availability(inventoryId));
    }

    /** bookingId comes from the X-Idempotency-Key header: same key -> same booking, no duplicate. */
    Dtos.BookingResponse hold(UUID bookingId, Dtos.HoldRequest req) {
        if (req == null || req.inventoryId() == null || req.userId() == null) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "inventoryId and userId are required");
        }
        requireInventory(req.inventoryId());

        // Idempotent replay: a hold already exists for this key -> return the same result, no new seat.
        Optional<Dtos.BookingResponse> existing = repo.find(bookingId);
        if (existing.isPresent()) return existing.get();

        long userIdx = repo.ensureUser(req.userId());
        for (int attempt = 0; attempt < HOLD_ATTEMPTS; attempt++) {
            try {
                Optional<Dtos.BookingResponse> held = repo.hold(bookingId, req.inventoryId(), userIdx);
                if (held.isPresent()) return held.get();
                // No free seat left in the inventory.
                throw new ResponseStatusException(HttpStatus.CONFLICT, "no seats available");
            } catch (DuplicateKeyException replay) {
                // A concurrent request with the same key inserted first (booking_id PK). Idempotent.
                return find(bookingId);
            } catch (DataIntegrityViolationException race) {
                // Lost the race for the chosen seat (exclusion violation). Retry: the next pick
                // skips it. ponytail: bounded retry, not a backoff loop; contention here is tiny.
            }
        }
        throw new ResponseStatusException(HttpStatus.CONFLICT, "could not acquire a seat, try again");
    }

    Dtos.BookingResponse confirm(UUID bookingId) {
        try {
            if (repo.confirm(bookingId)) return find(bookingId);
        } catch (DataIntegrityViolationException concurrentConfirm) {
            // A simultaneous confirm won the resources_booked PK race; fall through and report BOOKED.
        }
        Dtos.BookingResponse cur = find(bookingId); // throws 404 if unknown
        return switch (cur.status()) {
            case "BOOKED" -> cur;                    // already confirmed, idempotent
            case "EXPIRED" -> throw new ResponseStatusException(HttpStatus.CONFLICT, "hold expired");
            case "CANCELLED" -> throw new ResponseStatusException(HttpStatus.CONFLICT, "booking cancelled");
            default -> throw new ResponseStatusException(HttpStatus.CONFLICT, "cannot confirm");
        };
    }

    Dtos.BookingResponse cancel(UUID bookingId) {
        try {
            if (repo.cancel(bookingId)) return find(bookingId);
        } catch (DataIntegrityViolationException concurrentCancel) {
            // A simultaneous cancel won the bookings_canceled PK race; fall through and report CANCELLED.
        }
        Dtos.BookingResponse cur = find(bookingId); // throws 404 if unknown
        return switch (cur.status()) {
            case "CANCELLED" -> cur;                 // already cancelled, idempotent
            case "HELD", "EXPIRED" -> throw new ResponseStatusException(
                    HttpStatus.CONFLICT, "only a confirmed booking can be cancelled");
            default -> throw new ResponseStatusException(HttpStatus.CONFLICT, "cannot cancel");
        };
    }

    Dtos.BookingResponse get(UUID bookingId) {
        return find(bookingId);
    }

    List<Dtos.BookingResponse> userBookings(UUID userId) {
        return repo.userBookings(userId);
    }

    private Dtos.BookingResponse find(UUID bookingId) {
        return repo.find(bookingId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "booking not found"));
    }

    private void requireInventory(UUID inventoryId) {
        if (inventoryId == null || !repo.inventoryExists(inventoryId)) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "inventory not found");
        }
    }
}
