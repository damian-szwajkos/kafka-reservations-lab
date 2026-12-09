package lab.reservations.events;

/** Every message in this lab can describe itself in one line, for logs and the flow view. */
public interface LabEvent {

    String describe();
}
