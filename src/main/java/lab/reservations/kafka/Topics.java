package lab.reservations.kafka;

/** Topic and consumer group names, in one place. */
public final class Topics {

    /** Commands from the REST API. Key = resourceId, so all requests for one room stay in order. */
    public static final String RESERVATION_REQUESTED = "reservation.requested";

    /** Decisions from availability-service. Key = reservationId. */
    public static final String RESERVATION_STATUS = "reservation.status";

    /** Dead-letter topics: records that failed every retry, or could not even be deserialized. */
    public static final String DLT_SUFFIX = ".DLT";
    public static final String RESERVATION_REQUESTED_DLT = RESERVATION_REQUESTED + DLT_SUFFIX;
    public static final String RESERVATION_STATUS_DLT = RESERVATION_STATUS + DLT_SUFFIX;

    /** Consumer groups. Each one is also the id of its @KafkaListener container. */
    public static final String GROUP_AVAILABILITY = "availability-service";
    public static final String GROUP_RESERVATION = "reservation-service";
    public static final String GROUP_NOTIFICATION = "notification-service";
    public static final String GROUP_DLT_INSPECTOR = "dlt-inspector";

    private Topics() {
    }
}
