# BÀI 5: Thực hành Thiết kế Hệ thống Hướng Sự kiện và Xử lý Đơn hàng (Creative/Advanced)

### 1. Mô tả ngắn gọn ý đồ thiết kế quy trình 3 bước
Quy trình 3 bước này được thiết kế để mô phỏng một vòng đời phát triển phần mềm (SDLC) hoàn chỉnh cho một hệ thống phân tán phức tạp:
* **Bước 1 (Thiết kế cấp cao - High-level Architecture):** Yêu cầu AI phân tích và đối chiếu (Trade-offs) các công nghệ cốt lõi (Message Broker) để giải quyết bài toán giao tiếp bất đồng bộ giữa các microservices.
* **Bước 2 (Thiết kế chịu lỗi - Fault Tolerance & Resilience):** Không có hệ thống nào hoạt động hoàn hảo 100%. Đưa ra kịch bản "What-if" giúp kiểm chứng khả năng bảo toàn dữ liệu khi có sự cố, đồng thời thiết kế cơ chế Idempotency (chống trùng lặp) bằng Redis để bảo vệ trải nghiệm người dùng (không spam email).
* **Bước 3 (Thực thi mã nguồn - Implementation & CoT):** Biến thiết kế ở Bước 2 thành mã nguồn thực tế. Việc ép AI dùng kỹ thuật Chain-of-Thought (CoT) đảm bảo logic xử lý ngoại lệ, Retry và DLQ được lập luận chặt chẽ, không bỏ sót bất kỳ luồng lỗi nào trước khi sinh code.

---

### 2. Nội dung 3 Prompt được thiết kế

**Prompt Bước 1 (Tư vấn và lựa chọn Broker):**
> "Hãy đóng vai trò là một Kỹ sư Thiết kế Hệ thống (System Architect) của SpeedyCart. Hệ thống của chúng tôi vừa chuyển sang kiến trúc hướng sự kiện (Event-Driven Architecture). Khi đơn hàng hoàn tất, chúng tôi cần phân phối sự kiện `OrderCompletedEvent` cho 3 services độc lập: Gửi Email, Cộng điểm tích lũy, và Đóng gói nhà kho.
> Hãy đề xuất và so sánh 2 giải pháp Message Broker phổ biến: Apache Kafka và RabbitMQ cho bài toán này. Lập một bảng so sánh chi tiết dựa trên 3 tiêu chí: Hiệu năng (Performance), Khả năng mở rộng (Scalability), và Độ tin cậy/Bảo toàn dữ liệu (Reliability)."

**Prompt Bước 2 (Phân tích kịch bản sập hệ thống - What-if Scenario):**
> "Rất chi tiết. Tiếp tục với kiến trúc trên, hãy phân tích kịch bản sự cố (What-if): Nếu dịch vụ gửi Email (Email Service) bị sập nguồn trong 3 tiếng, các tin nhắn sự kiện trên Broker có bị mất không? Khi Email Service hoạt động trở lại, nó sẽ xử lý các tin nhắn tồn đọng ra sao?
> Đặc biệt quan trọng: Làm thế nào để đảm bảo hệ thống chỉ gửi đúng 1 email cho mỗi đơn hàng (tính năng Idempotency - chống trùng lặp) dù tin nhắn có thể bị Broker gửi lại nhiều lần? Hãy đề xuất và giải thích cơ chế sử dụng Redis làm Idempotency Key Store cho bài toán này."

**Prompt Bước 3 (Sinh mã nguồn với cấu trúc CoT):**
> "Hoàn hảo. Bây giờ hãy chuyển vai trò sang một Senior Java Developer. Dựa trên thiết kế ở Bước 2, hãy viết mã nguồn Java Spring Boot cho Kafka Consumer có tên `OrderEventListener` thuộc Email Service.
> YÊU CẦU BẮT BUỘC (Áp dụng Chain-of-Thought - CoT): Đừng viết code ngay, hãy suy luận từng bước logic xử lý trước ra màn hình:
> 1. Nhận message.
> 2. Kiểm tra Redis xem eventId đã xử lý chưa (Idempotency).
> 3. Gọi Mail Server.
> 4. Xử lý ngoại lệ, Retry và Dead Letter Queue (DLQ).
     > Ràng buộc mã nguồn: Sử dụng `@KafkaListener`, dùng `StringRedisTemplate` (lệnh SETNX / setIfAbsent) để khóa sự kiện. Sử dụng `@RetryableTopic` của Spring Kafka để tự động Retry 3 lần nếu lỗi mạng Mail Server, sau đó đẩy xuống DLQ. Ghi log chi tiết bằng `@Slf4j`."

---

### 3. Minh chứng thực tế (Log Chat chạy thử nghiệm với AI)

#### LƯỢT CHAT 1: Tư vấn và lựa chọn Broker (Bước 1)
```text
[AI]: Chào bạn, để phân phối sự kiện `OrderCompletedEvent` cho nhiều consumer độc lập (Mô hình Pub/Sub), cả Kafka và RabbitMQ đều là những lựa chọn xuất sắc. Dưới đây là bảng so sánh chi tiết để bạn cân nhắc:

| Tiêu chí | Apache Kafka | RabbitMQ |
| :--- | :--- | :--- |
| **Bản chất kiến trúc** | Phân tán, lưu trữ sự kiện dạng nhật ký (Append-only Log). Mô hình Pull (Consumer tự kéo dữ liệu). | Message Broker truyền thống. Mô hình Push (Broker chủ động đẩy dữ liệu cho Consumer). |
| **Hiệu năng (Performance)** | Thông lượng cực khủng (hàng triệu messages/s). Phù hợp cho xử lý Big Data và luồng sự kiện liên tục. | Thông lượng trung bình - cao (hàng chục đến trăm ngàn messages/s). Độ trễ (latency) cực thấp. |
| **Khả năng mở rộng (Scalability)** | Mở rộng ngang (Scale-out) cực tốt nhờ cơ chế Partition. Dễ dàng thêm node mà không gián đoạn. | Khả năng mở rộng bị giới hạn hơn ở mô hình cluster tĩnh, có thể gây nghẽn cổ chai nếu cấu hình không khéo. |
| **Độ tin cậy (Reliability)** | Dữ liệu được lưu bền vững trên ổ đĩa (Disk-based) theo thời gian cấu hình (vd: 7 ngày). Cho phép đọc lại (Replay) tin nhắn cũ. | Tin nhắn sẽ bị xóa ngay sau khi Consumer xác nhận (ACK). Cần cấu hình Persistent Queue để tránh mất dữ liệu khi sập server. |

**Đề xuất cho SpeedyCart:** Nếu bạn cần khả năng lưu vết sự kiện dài hạn (Replay Events) và dự phóng lượng đơn hàng cực lớn trong tương lai, **Kafka** là lựa chọn kiến trúc hiện đại và tốt nhất. Nếu bạn ưu tiên sự dễ dàng trong cấu hình định tuyến (Routing logic) phức tạp, hãy chọn RabbitMQ.

[AI]: Phân tích kịch bản sự cố sập Email Service:

**1. Tin nhắn có bị mất không?**
Câu trả lời là **KHÔNG**. Trong môi trường Kafka, dữ liệu sự kiện được lưu trữ bền vững trên ổ đĩa của Kafka Cluster (Retention Policy). Khi Email Service bị sập, các tin nhắn `OrderCompletedEvent` vẫn nằm an toàn trên Kafka. Khi Email Service khởi động lại, nó sẽ tiếp tục đọc (consume) từ vị trí (Offset) cuối cùng mà nó đã đọc thành công trước khi sập.

**2. Bài toán chống gửi trùng email (Idempotency)**
Trong quá trình khởi động lại hoặc khi có lỗi mạng chập chờn, Kafka có thể gửi lại cùng một tin nhắn (At-least-once delivery). Để đảm bảo không spam khách hàng, Email Service phải có tính chất Idempotency (xử lý 1 hay N lần thì kết quả vẫn như nhau).

**Giải pháp với Redis Idempotency Key Store:**
- Mỗi `OrderCompletedEvent` phải chứa một mã định danh duy nhất (ví dụ: `eventId` hoặc `orderId`).
- Khi Consumer nhận được tin nhắn, nó sẽ kết nối với Redis và thực hiện lệnh `SETNX` (Set if Not eXists) với key là `processed_event:{eventId}`.
- Nếu Redis trả về `TRUE` (1): Tức là sự kiện này chưa từng được xử lý. Email Service sẽ gửi thư, sau đó set thời gian hết hạn (TTL) cho key này trong Redis (vd: 24h) để giải phóng RAM.
- Nếu Redis trả về `FALSE` (0): Tức là key đã tồn tại (sự kiện đã được xử lý trước đó). Email Service chỉ cần ghi log bỏ qua (Skip) và báo ACK cho Kafka để hoàn tất tin nhắn.

[AI]:
**[Phân tích tư duy từng bước - Chain-of-Thought]**
1. **Lắng nghe sự kiện:** Khởi tạo hàm `handleOrderEvent` với annotation `@KafkaListener` để nhận tin nhắn từ topic `order_events`.
2. **Kiểm tra Idempotency:** Sử dụng `StringRedisTemplate.opsForValue().setIfAbsent()`. Khóa key trong 24 giờ. Nếu kết quả là `false`, log cảnh báo "Sự kiện đã xử lý" và kết thúc luồng (return).
3. **Thực thi nghiệp vụ:** Nếu key được set thành công (lần đầu), gọi service gửi email thực tế cho khách hàng.
4. **Xử lý ngoại lệ (Retry & DLQ):** Gửi email liên quan đến Network (gọi API Mailgun/Sendgrid), rất dễ xảy ra lỗi timeout. Ta sẽ dùng `@RetryableTopic(attempts = 3)` của Spring Kafka. 
   * Nếu có Exception, Kafka tự động gửi lại tin nhắn vào topic Retry.
   * Nếu gửi lại 3 lần vẫn lỗi, Kafka tự động đẩy tin nhắn sang Dead Letter Topic (DLT) để nhân viên kỹ thuật xử lý thủ công sau, không làm nghẽn các đơn hàng khác.
   * Trong trường hợp gửi email thất bại, ta phải XÓA key trong Redis đi để lần Retry sau còn có thể thực hiện được.

**[Mã nguồn Java Spring Boot]**
```java
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.DltStrategy;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

import java.time.Duration;

@Slf4j
@Service
public class OrderEventListener {

    private final StringRedisTemplate redisTemplate;
    private final EmailSenderService emailSenderService;

    public OrderEventListener(StringRedisTemplate redisTemplate, EmailSenderService emailSenderService) {
        this.redisTemplate = redisTemplate;
        this.emailSenderService = emailSenderService;
    }

    /**
     * Lắng nghe sự kiện từ topic. 
     * Tự động thử lại 3 lần nếu có lỗi. Nếu thất bại hoàn toàn, đẩy vào DLT.
     */
    @RetryableTopic(
            attempts = "3",
            dltStrategy = DltStrategy.FAIL_ON_ERROR,
            autoCreateTopics = "true"
    )
    @KafkaListener(topics = "order_events", groupId = "email_service_group")
    public void handleOrderEvent(OrderCompletedEvent event) {
        String eventId = event.getEventId();
        String redisKey = "idempotency:email_event:" + eventId;

        log.info(" Nhận sự kiện đơn hàng: {}. Bắt đầu kiểm tra chống trùng lặp...", eventId);

        // Bước 1: Kiểm tra Idempotency với Redis SETNX
        Boolean isFirstTime = redisTemplate.opsForValue()
                .setIfAbsent(redisKey, "PROCESSING", Duration.ofHours(24));

        if (Boolean.FALSE.equals(isFirstTime)) {
            log.warn("Sự kiện {} đã được xử lý trước đó. Bỏ qua để chống spam email.", eventId);
            return;
        }

        // Bước 2: Thực thi gửi email
        try {
            log.info("Đang gửi email xác nhận cho đơn hàng: {}", event.getOrderId());
            emailSenderService.sendOrderConfirmation(event);
            
            // Cập nhật trạng thái thành công trong Redis
            redisTemplate.opsForValue().set(redisKey, "COMPLETED", Duration.ofHours(24));
            log.info("Gửi email thành công cho đơn hàng: {}", event.getOrderId());

        } catch (Exception e) {
            log.error("Lỗi khi gửi email cho sự kiện {}: {}. Hệ thống sẽ Retry.", eventId, e.getMessage());
            // XÓA key trong Redis để cho phép các lần Retry sau từ Kafka vượt qua rào chắn Idempotency
            redisTemplate.delete(redisKey);
            
            // Ném ngoại lệ để kích hoạt cơ chế RetryableTopic của Spring Kafka
            throw new RuntimeException("Gửi email thất bại, yêu cầu thử lại", e);
        }
    }

    /**
     * Xử lý tin nhắn rơi vào Dead Letter Queue (DLQ) sau 3 lần Retry thất bại
     */
    @DltHandler
    public void handleDeadLetterQueue(OrderCompletedEvent event, @Header(KafkaHeaders.RECORD_METADATA_TOPIC) String topic) {
        log.error("[DLQ ALERT] Sự kiện {} đã thất bại hoàn toàn sau 3 lần retry từ topic {}. Cần can thiệp thủ công!", 
                event.getEventId(), topic);
        // Có thể lưu vào Database bảng "failed_events" để xử lý tay sau.
    }
}