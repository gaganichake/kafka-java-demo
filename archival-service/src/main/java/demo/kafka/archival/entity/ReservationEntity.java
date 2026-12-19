package demo.kafka.archival.entity;

import jakarta.persistence.*;

import java.time.Instant;

// One archived reservation message, with the Kafka position it was read from.
@Entity
@Table(name = "reservations")
public class ReservationEntity {

    @Id
    private Integer reservationId;

    @Column(nullable = false)
    private Integer eventId;

    @Lob
    @Column(nullable = false)
    private String reservationJson;

    @Column(nullable = false)
    private String topic;

    @Column(name = "kafka_partition", nullable = false) // "partition" is a reserved word in H2
    private Integer partition;

    @Column(name = "kafka_offset", nullable = false)
    private Long offset;

    @Column(nullable = false)
    private Instant archivedAt;

    protected ReservationEntity() {
    }

    public ReservationEntity(Integer reservationId, Integer eventId, String reservationJson,
                             String topic, Integer partition, Long offset) {
        this.reservationId = reservationId;
        this.eventId = eventId;
        this.reservationJson = reservationJson;
        this.topic = topic;
        this.partition = partition;
        this.offset = offset;
        this.archivedAt = Instant.now();
    }

    public Integer getReservationId() {
        return reservationId;
    }

    public Integer getEventId() {
        return eventId;
    }

    public String getReservationJson() {
        return reservationJson;
    }

    public String getTopic() {
        return topic;
    }

    public Integer getPartition() {
        return partition;
    }

    public Long getOffset() {
        return offset;
    }

    public Instant getArchivedAt() {
        return archivedAt;
    }
}
