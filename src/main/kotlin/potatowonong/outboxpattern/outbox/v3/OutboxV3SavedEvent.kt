package potatowonong.outboxpattern.outbox.v3

/** (v3) outbox 행이 저장됐음을 알리는 스프링 애플리케이션 이벤트. 커밋 후 즉시 발행에 쓴다. */
data class OutboxV3SavedEvent(
    val outboxId: Long,
    val topic: String,
    val key: String,
    val payload: String,
)
