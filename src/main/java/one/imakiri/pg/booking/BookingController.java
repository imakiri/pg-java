package one.imakiri.pg.booking;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.UUID;

/** REST endpoints for inventory + booking lifecycle. X-Idempotency-Key is intentionally ignored. */
@RestController
class BookingController {

    private final BookingService service;

    BookingController(BookingService service) {
        this.service = service;
    }

    @PostMapping("/api/inventory")
    Dtos.InventoryResponse createInventory() {
        return service.createInventory();
    }

    @GetMapping("/api/inventory/{id}/availability")
    Dtos.AvailabilityResponse availability(@PathVariable UUID id) {
        return service.availability(id);
    }

    @PostMapping("/api/bookings/hold")
    Dtos.BookingResponse hold(@RequestHeader("X-Idempotency-Key") UUID idempotencyKey,
                              @RequestBody Dtos.HoldRequest req) {
        return service.hold(idempotencyKey, req);
    }

    @PostMapping("/api/bookings/{id}/confirm")
    Dtos.BookingResponse confirm(@RequestHeader("X-Idempotency-Key") String idempotencyKey,
                                 @PathVariable UUID id) {
        // Header required by spec but a dummy for confirm: String, so any value is accepted and ignored.
        return service.confirm(id);
    }

    @PostMapping("/api/bookings/{id}/cancel")
    Dtos.BookingResponse cancel(@PathVariable UUID id) {
        return service.cancel(id);
    }

    @GetMapping("/api/bookings/{id}")
    Dtos.BookingResponse get(@PathVariable UUID id) {
        return service.get(id);
    }

    @GetMapping("/api/users/{userId}/bookings")
    List<Dtos.BookingResponse> userBookings(@PathVariable UUID userId) {
        return service.userBookings(userId);
    }
}
