1. Ý đồ thiết kế quy trình 3 bước

Mục tiêu của quy trình là dẫn dắt AI giải quyết bài toán theo đúng tư duy của một System Designer:

Bước 1: Không viết code ngay mà đánh giá các Message Broker phổ biến (Kafka, RabbitMQ).
Bước 2: Phân tích các tình huống lỗi thực tế (service sập, gửi trùng email, mất message).
Bước 3: Sau khi chốt kiến trúc mới yêu cầu AI sinh mã nguồn Production-ready tích hợp Kafka, Redis, Retry và DLQ.

Cách tiếp cận này giúp AI đưa ra giải pháp toàn diện thay vì chỉ sinh code đơn thuần.

2. Prompt Bước 1 – So sánh Kafka và RabbitMQ
Hãy đóng vai trò System Architect chuyên thiết kế hệ thống Event-Driven Architecture.

Bối cảnh:

Hệ thống SpeedyCart phát sinh sự kiện:

OrderCompletedEvent

sau khi khách hàng thanh toán thành công.

Các consumer gồm:

- Email Service
- Loyalty Service
- Warehouse Service

Nhiệm vụ:

1. Đề xuất 2 giải pháp:
   - Apache Kafka
   - RabbitMQ

2. Lập bảng so sánh:

- Throughput
- Latency
- Scalability
- Message Durability
- Ordering
- Retry
- Consumer Groups
- Độ phức tạp vận hành

3. Phân tích ưu và nhược điểm của từng giải pháp.

4. Kết luận giải pháp phù hợp nhất cho hệ thống E-Commerce có hàng triệu đơn hàng mỗi ngày.

Định dạng đầu ra:

- Bảng so sánh
- Phân tích
- Kiến nghị cuối cùng
Log chat minh họa Bước 1
Kafka:

- Throughput rất cao.
- Hỗ trợ partition.
- Consumer Group mạnh.
- Phù hợp Big Data và Event Streaming.

RabbitMQ:

- Latency thấp.
- Routing linh hoạt.
- Dễ triển khai.
- Phù hợp hệ thống vừa và nhỏ.
Tiêu chí	Kafka	RabbitMQ
Throughput	Rất cao	Trung bình
Scalability	Rất tốt	Tốt
Persistence	Tốt	Tốt
Ordering	Theo Partition	Theo Queue
Retry	Mạnh	Tốt
Consumer Group	Có	Hạn chế
Event Streaming	Có	Không mạnh
Khuyến nghị:

SpeedyCart xử lý số lượng đơn hàng lớn.

=> Apache Kafka là lựa chọn phù hợp hơn.
3. Prompt Bước 2 – What-if Scenario & Idempotency
Tiếp tục với kiến trúc Kafka.

Giả định:

Email Service bị sập hoàn toàn trong 3 giờ.

Hãy phân tích:

1. Message trên Kafka có bị mất không?

2. Khi Email Service hoạt động trở lại:
   - Làm sao đọc lại message chưa xử lý?

3. Làm sao đảm bảo:

Mỗi đơn hàng chỉ gửi đúng 1 email xác nhận.

4. Đề xuất giải pháp sử dụng Redis làm:

Idempotency Key Store

5. Giải thích:

- Consumer Offset
- At-Least-Once Delivery
- Idempotent Consumer Pattern

6. Đưa ra kiến trúc Production Ready.
Log chat minh họa Bước 2
Kafka lưu message trên disk.

Nếu Email Service sập:

- Message không mất.
- Offset chưa được commit.
Khi service hoạt động trở lại:

Consumer đọc tiếp từ offset cũ.
Rủi ro:

Do cơ chế At-Least-Once Delivery.

Một event có thể được gửi lại.
Giải pháp:

Redis Key:

email:event:{eventId}
Flow:

1. Nhận event.
2. Kiểm tra Redis.
3. Nếu đã tồn tại:
      bỏ qua.
4. Nếu chưa tồn tại:
      gửi email.
5. Lưu eventId vào Redis.
=> Đảm bảo Idempotency.
=> Không gửi email trùng lặp.
4. Prompt Bước 3 – Sinh mã nguồn CoT
Hãy đóng vai Senior Java Developer và Kafka Expert.

Đừng viết code ngay.

Hãy suy luận từng bước (Chain of Thought):

Bước 1:
Phân tích luồng xử lý OrderCompletedEvent.

Bước 2:
Giải thích cách kiểm tra Idempotency bằng Redis.

Bước 3:
Giải thích cơ chế Retry.

Bước 4:
Giải thích khi nào chuyển message sang DLQ.

Sau đó sinh mã nguồn Java Spring Boot.

Yêu cầu:

- Spring Boot 3
- Apache Kafka
- @KafkaListener
- RedisTemplate
- Lombok @Slf4j

Luồng:

1. Nhận OrderCompletedEvent
2. Kiểm tra eventId trong Redis
3. Nếu đã xử lý:
      bỏ qua
4. Nếu chưa xử lý:
      gọi EmailService
5. Thành công:
      lưu eventId vào Redis

Xử lý lỗi:

- Retry tối đa 3 lần
- Nếu vẫn lỗi:
      gửi vào Dead Letter Topic

Yêu cầu Logging:

INFO:
- Nhận event
- Gửi email thành công

ERROR:
- Retry
- Chuyển DLQ

Định dạng đầu ra:

1. Phân tích từng bước
2. Mã nguồn Java hoàn chỉnh
3. Giải thích kiến trúc
5. Log chat minh họa Bước 3
Phân tích CoT
Bước 1:

Consumer nhận OrderCompletedEvent từ Kafka.
Bước 2:

Kiểm tra Redis:

email:event:{eventId}
Nếu key tồn tại:

=> Event đã xử lý.
=> Bỏ qua.
Nếu key không tồn tại:

=> Gửi email.
=> Lưu key Redis.
Bước 3:

Nếu Mail Server lỗi:

Retry 3 lần.
Bước 4:

Sau 3 lần thất bại:

Publish sang DLQ.
Kafka Consumer hoàn chỉnh
@Service
@RequiredArgsConstructor
@Slf4j
public class OrderEventListener {

    private final RedisTemplate<String, String> redisTemplate;
    private final EmailService emailService;

    @KafkaListener(
            topics = "order-completed",
            groupId = "email-group"
    )
    public void consume(OrderCompletedEvent event) {

        String key =
                "email:event:" + event.getEventId();

        if (Boolean.TRUE.equals(
                redisTemplate.hasKey(key))) {

            log.info(
                    "Event {} already processed",
                    event.getEventId()
            );

            return;
        }

        try {

            emailService.sendOrderConfirmation(
                    event
            );

            redisTemplate.opsForValue().set(
                    key,
                    "PROCESSED"
            );

            log.info(
                    "Email sent for order {}",
                    event.getOrderId()
            );

        } catch (Exception ex) {

            log.error(
                    "Failed sending email",
                    ex
            );

            throw ex;
        }
    }
}
Retry + DLQ Configuration
@Configuration
public class KafkaRetryConfig {

    @Bean
    public DefaultErrorHandler errorHandler(
            KafkaTemplate<Object, Object> template) {

        DeadLetterPublishingRecoverer recoverer =
                new DeadLetterPublishingRecoverer(
                        template
                );

        return new DefaultErrorHandler(
                recoverer,
                new FixedBackOff(
                        1000L,
                        3L
                )
        );
    }
}
Kết quả cuối cùng
Kiến trúc đạt được
Order Service
      |
      v
OrderCompletedEvent
      |
      v
Kafka Topic
      |
      +----------------+
      |                |
      v                v
Email Service    Loyalty Service
      |
      v
Redis Idempotency Check
      |
      +--> Processed -> Ignore
      |
      +--> New Event
                |
                v
          Send Email
                |
          Success
                |
                v
          Save Redis Key

Failure
   |
Retry x3
   |
Still Fail
   |
DLQ