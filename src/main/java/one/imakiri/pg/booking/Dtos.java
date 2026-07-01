package one.imakiri.pg.booking;

import java.time.OffsetDateTime;
import java.util.UUID;

/** Request/response payloads for the booking API. Package-private: only this module uses them. */
final class Dtos {
    private Dtos() {}

    record InventoryResponse(UUID inventoryId) {}

    record AvailabilityResponse(UUID inventoryId, int available) {}

    record HoldRequest(UUID inventoryId, UUID userId) {}

    /** Used for hold, confirm, cancel and status responses. expiresAt is the hold window end. */
    record BookingResponse(UUID bookingId, String status, OffsetDateTime expiresAt) {}
}
