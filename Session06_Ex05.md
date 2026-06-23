Mô tả ý đồ thiết kế quy trình 3 bước

Quy trình được thiết kế theo hướng từ kiến trúc → độ tin cậy → hiện thực hóa bằng mã nguồn:

Bước 1 (Architecture Decision):
So sánh Kafka và RabbitMQ để lựa chọn Message Broker phù hợp cho Event-Driven Architecture của SpeedyCart.
Bước 2 (Reliability & Fault Tolerance):
Kiểm tra khả năng chịu lỗi khi một Consumer bị sập trong thời gian dài, đồng thời thiết kế cơ chế chống xử lý trùng lặp (Idempotency) bằng Redis.
Bước 3 (Implementation):
Sinh mã nguồn Spring Boot Kafka Consumer theo thiết kế đã chọn, tích hợp Redis Idempotency, Retry và Dead Letter Queue (DLQ).

ROLE

Bạn là Principal Solution Architect với hơn 15 năm kinh nghiệm xây dựng hệ thống E-Commerce, Event-Driven Architecture, Kafka và RabbitMQ.

CONTEXT

Hệ thống SpeedyCart phát sinh sự kiện:

OrderCompletedEvent

sau khi đơn hàng thanh toán thành công.

Các dịch vụ cần subscribe:

Email Service
Loyalty Service
Warehouse Service

Mục tiêu:

API phản hồi nhanh
Các service hoạt động độc lập
Khả năng mở rộng cao
Không làm mất sự kiện
TASK

Hãy đề xuất và so sánh 2 giải pháp:

Apache Kafka
RabbitMQ

Yêu cầu phân tích:

Kiến trúc hoạt động
Throughput
Latency
Scalability
Message Durability
Ordering Guarantee
Replay Event
Consumer Group
Operational Complexity
Cost vận hành

Xuất kết quả:

Bảng so sánh chi tiết.
Ưu điểm.
Nhược điểm.
Trường hợp sử dụng phù hợp.
Khuyến nghị cuối cùng cho SpeedyCart.

Trình bày theo góc nhìn System Design Interview.

Phân tích System Design Interview: Kafka vs RabbitMQ cho SpeedyCart
1. Bài toán

Sau khi đơn hàng thanh toán thành công, hệ thống phát sinh:

OrderCompletedEvent

Các subscriber:

Email Service → gửi email xác nhận
Loyalty Service → cộng điểm thưởng
Warehouse Service → tạo yêu cầu đóng gói

Yêu cầu kiến trúc:

API trả về nhanh
Các service tách biệt hoàn toàn
Có thể mở rộng khi traffic tăng
Không mất event
Hỗ trợ thêm subscriber trong tương lai
2. Kiến trúc tổng quát
Kafka
                 +----------------+
                 | Order Service  |
                 +--------+-------+
                          |
                          | Publish
                          v
                  +---------------+
                  | Kafka Topic   |
                  | OrderCompleted|
                  +-------+-------+
                          |
      +-------------------+-------------------+
      |                   |                   |
      v                   v                   v

+-----------+     +-------------+     +--------------+
| Email     |     | Loyalty     |     | Warehouse    |
| Consumer  |     | Consumer    |     | Consumer     |
+-----------+     +-------------+     +--------------+

Kafka lưu event dưới dạng immutable log.

Consumer tự đọc offset của mình.

RabbitMQ
                 +----------------+
                 | Order Service  |
                 +--------+-------+
                          |
                          | Publish
                          v
                 +----------------+
                 | Fanout Exchange|
                 +--------+-------+
                          |
       +------------------+------------------+
       |                  |                  |
       v                  v                  v

   Queue Email      Queue Loyalty      Queue Warehouse
       |                  |                  |
       v                  v                  v

 Email Service    Loyalty Service    Warehouse Service

RabbitMQ sử dụng Exchange → Route → Queue.

3. Bảng so sánh chi tiết
Tiêu chí	Kafka	RabbitMQ
Kiến trúc	Distributed Commit Log	Message Broker
Mô hình	Publish/Subscribe Event Streaming	Queue-based Messaging
Throughput	Rất cao (hàng triệu msg/s)	Cao nhưng thấp hơn Kafka
Latency	Thấp (ms)	Rất thấp (sub-ms đến ms)
Scalability	Horizontal cực mạnh	Tốt nhưng hạn chế hơn
Durability	Rất mạnh	Tốt
Replay Event	Native Support	Khó khăn
Ordering	Theo Partition	Theo Queue
Consumer Group	Native	Không native
Event Retention	Ngày/tháng/năm	Thường bị xóa sau consume
Backpressure	Tốt	Có
Message History	Có	Không
Event Sourcing	Rất phù hợp	Không phù hợp
Streaming Analytics	Hỗ trợ mạnh	Yếu
Learning Curve	Cao	Thấp
Vận hành	Phức tạp	Dễ hơn
Chi phí hạ tầng	Cao hơn	Thấp hơn
4. Throughput
Kafka

Thiết kế cho Big Data và Event Streaming.

Ví dụ:

100.000 orders/s

OrderCompletedEvent

→ Kafka vẫn xử lý tốt

Các công ty lớn sử dụng:

LinkedIn
Netflix
Uber

Kafka có thể đạt:

Millions messages/sec
RabbitMQ

Thông thường:

10.000 - 100.000 msg/s

hoặc cao hơn nếu tuning tốt.

Đủ cho:

Notification
Payment Event
Order Event

nhưng không mạnh bằng Kafka.

5. Latency
RabbitMQ thắng

RabbitMQ được tối ưu cho:

Request → Queue → Consumer

Latency rất thấp.

Microseconds - Milliseconds
Kafka

Kafka tối ưu throughput hơn latency.

Milliseconds

Thông thường:

5ms - 20ms
6. Scalability
Kafka

Kafka sinh ra để scale ngang.

Ví dụ:

Topic: OrderCompleted

Partition 1
Partition 2
Partition 3
Partition 4

Consumer Group:

Warehouse-1
Warehouse-2
Warehouse-3
Warehouse-4

Mỗi consumer xử lý một partition.

Scale gần như tuyến tính.

RabbitMQ

Scale được:

Queue Clustering
Sharding
Federation

Tuy nhiên phức tạp hơn và hiệu quả không bằng Kafka khi khối lượng rất lớn.

7. Message Durability
Kafka

Event được ghi xuống disk ngay từ đầu.

Retention = 30 ngày

Ví dụ:

Order #1001 Completed

vẫn còn tồn tại sau:

1 ngày
7 ngày
30 ngày

Consumer mới có thể đọc lại.

RabbitMQ

Thông thường:

Consumer ACK
→ Message bị xóa

Nếu cần giữ lâu:

Dead Letter
Backup
Archive

phải cấu hình thêm.

8. Ordering Guarantee
Kafka

Ordering chỉ đảm bảo trong cùng partition.

Customer A
Order1
Order2
Order3

Nếu partition key:

customerId

thứ tự vẫn giữ nguyên.

RabbitMQ

Một queue:

Message1
Message2
Message3

được xử lý theo FIFO.

Dễ hiểu hơn Kafka.

9. Replay Event

Đây là khác biệt lớn nhất.

Kafka

Consumer có offset.

Offset 1
Offset 2
Offset 3
...

Có thể:

Reset Offset

và đọc lại toàn bộ lịch sử.

Ví dụ:

Loyalty Service bị lỗi 2 ngày.

Sau khi fix:

Replay Event

toàn bộ điểm thưởng được tính lại.

RabbitMQ

Không phải thiết kế mặc định.

Message đã ACK:

=> mất

Muốn replay:

Lưu DB
Lưu S3
Dead Letter Queue

rất bất tiện.

10. Consumer Group
Kafka

Native Feature.

Warehouse Group
Warehouse-1
Warehouse-2
Warehouse-3

Kafka tự cân bằng tải.

RabbitMQ

Thực hiện bằng:

Multiple Consumers

trên cùng queue.

Hoạt động được nhưng không mạnh bằng cơ chế Consumer Group của Kafka.

11. Độ phức tạp vận hành
RabbitMQ

Ưu điểm:

Cài nhanh
Dễ học
Dễ monitor

Một team nhỏ có thể quản lý.

Kafka

Yêu cầu hiểu:

Broker
Topic
Partition
Replication
Offset
Rebalancing

Vận hành khó hơn đáng kể.

12. Chi phí vận hành
RabbitMQ
CPU thấp
RAM thấp
Ít node hơn

Chi phí nhỏ.

Kafka

Cần:

Nhiều Disk
Replication
Nhiều Broker
Monitoring

Chi phí cao hơn.

13. Ưu và nhược điểm
Kafka
Ưu điểm

✅ Throughput cực lớn

✅ Scale ngang mạnh

✅ Event Replay

✅ Consumer Group mạnh

✅ Event Sourcing

✅ Audit History

✅ Không mất event khi consumer downtime

Nhược điểm

❌ Học khó

❌ Vận hành phức tạp

❌ Chi phí cao hơn

❌ Ordering chỉ trong partition

RabbitMQ
Ưu điểm

✅ Dễ triển khai

✅ Latency thấp

✅ Routing mạnh (Direct/Fanout/Topic)

✅ Phù hợp workflow và task queue

✅ Chi phí thấp

Nhược điểm

❌ Replay kém

❌ Scale lớn khó hơn

❌ Không phù hợp Event Streaming

❌ Message history hạn chế

14. Trường hợp sử dụng phù hợp
Chọn RabbitMQ khi
Task Queue
Email Queue
Notification
Payment Callback
Background Job
RPC
Workflow Engine

Ví dụ:

User Register
→ Send Email
Chọn Kafka khi
Order Event
User Activity Event
Clickstream
Inventory Event
Financial Event
Audit Log
Event Sourcing
Microservice Integration

Ví dụ:

OrderCompletedEvent
InventoryUpdatedEvent
PaymentCompletedEvent
15. Khuyến nghị cuối cùng cho SpeedyCart
Nếu SpeedyCart là hệ thống E-Commerce hiện đại theo Event-Driven Architecture

Tôi sẽ chọn Apache Kafka.

Lý do

OrderCompletedEvent là Business Event quan trọng:

Order Service
   |
   +--> Email
   +--> Loyalty
   +--> Warehouse
   +--> Analytics (tương lai)
   +--> Recommendation (tương lai)
   +--> Fraud Detection (tương lai)

Yêu cầu:

Không mất event
Thêm subscriber không ảnh hưởng hệ thống hiện tại
Replay khi service lỗi
Scale tới hàng triệu đơn hàng

Kafka đáp ứng tốt hơn RabbitMQ.

Kiến trúc đề xuất
Order Service
      |
      v
  Kafka Topic
 OrderCompleted
      |
+-----+------+-------+
|            |       |
v            v       v

Email     Loyalty  Warehouse
Group      Group     Group
Quyết định trong System Design Interview
Quy mô hệ thống	Khuyến nghị
Startup nhỏ	RabbitMQ
E-Commerce trung bình	Kafka hoặc RabbitMQ
Large-scale E-Commerce	Kafka
Event-Driven Architecture	Kafka
Event Sourcing	Kafka
Audit & Replay	Kafka

Kết luận: Với SpeedyCart có định hướng microservices, event-driven, nhiều subscriber và yêu cầu "không mất sự kiện", Kafka là lựa chọn chiến lược dài hạn. RabbitMQ vẫn là lựa chọn tốt cho các task queue đơn giản, nhưng Kafka phù hợp hơn cho việc phát tán OrderCompletedEvent ở quy mô lớn.

ROLE

Bạn là Distributed System Architect và Reliability Engineer.

CONTEXT

Hệ thống SpeedyCart sử dụng Kafka.

Topic:

order-completed

Consumers:

Email Service
Loyalty Service
Warehouse Service

Giả sử:

Email Service bị sập hoàn toàn trong 3 giờ.

Trong thời gian đó:

Kafka vẫn nhận OrderCompletedEvent liên tục.
Loyalty Service và Warehouse Service vẫn hoạt động bình thường.
WHAT-IF SCENARIO

Hãy trả lời:

Các message có bị mất không?
Kafka lưu message ở đâu?
Consumer Offset hoạt động như thế nào?
Khi Email Service hoạt động lại:
Làm sao đọc tiếp từ vị trí cũ?
Làm sao tránh gửi trùng email?
REQUIREMENT

Đề xuất giải pháp Idempotency bằng Redis:

Redis Key:

email_sent:{eventId}

Yêu cầu:

Mô tả luồng xử lý.
Pseudocode.
TTL đề xuất.
Ưu điểm.
Các edge cases cần lưu ý.

Cuối cùng hãy mô tả kiến trúc xử lý Exactly-Once Effect ở tầng ứng dụng.

1. Các message có bị mất không?

Không, nếu Kafka được cấu hình đúng.

Giả sử:

Topic: order-completed

Replication Factor = 3
acks=all
min.insync.replicas=2

Luồng:

Order Service
      |
      v
Kafka Broker
      |
      +--> Loyalty Consumer
      +--> Warehouse Consumer
      +--> Email Consumer (DOWN)

Trong 3 giờ Email Service bị sập:

Producer vẫn publish event
Kafka vẫn ghi event xuống disk
Loyalty Service vẫn consume
Warehouse Service vẫn consume
Email Service không consume được

Kết quả:

Event KHÔNG bị mất
Event bị backlog lại

Kafka được thiết kế để tách biệt:

Producer
Consumer
Storage

Consumer chết không ảnh hưởng việc lưu trữ event.

2. Kafka lưu message ở đâu?

Kafka lưu message trên disk của broker.

Ví dụ:

Topic: order-completed

Partition-0
Partition-1
Partition-2

Trên server:

/var/lib/kafka/data/

order-completed-0/
order-completed-1/
order-completed-2/

Bên trong:

000000000000.log
000000001000.log
000000002000.log

Mỗi event được append liên tục:

Offset 1000
Offset 1001
Offset 1002
Offset 1003
...

Kafka thực chất là:

Distributed Append-Only Log
3. Consumer Offset hoạt động như thế nào?

Mỗi Consumer Group có offset riêng.

Ví dụ:

Topic: order-completed

Consumer Groups:

email-group
loyalty-group
warehouse-group

Kafka lưu:

email-group      -> offset 1000
loyalty-group    -> offset 1500
warehouse-group  -> offset 1500

Loyalty đã xử lý đến:

Offset 1500

Email Service chết ở:

Offset 1000

Trong 3 giờ:

Kafka tiếp tục ghi

Offset 1001
Offset 1002
...
Offset 5000

Email offset vẫn:

1000

Không thay đổi.

4. Khi Email Service hoạt động lại
Đọc tiếp từ vị trí cũ

Email Consumer restart:

Consumer Group = email-group

Kafka tìm offset cuối cùng:

email-group = 1000

Consumer tiếp tục:

1001
1002
1003
...
5000

Không cần đọc lại từ đầu.

Minh họa
Before crash

Offset:
1000 processed
1001 processed
1002 processed

Email Service DOWN

Trong thời gian downtime:

1003
1004
1005
...
5000

Khi restart:

Read from 1003
5. Tại sao vẫn có nguy cơ gửi email trùng?

Giả sử:

Consume event
↓
Send email SUCCESS
↓
CRASH
↓
Offset chưa commit

Kafka nghĩ:

Message chưa xử lý

Khi restart:

Read lại event

Email gửi lần nữa.

Kết quả:

Khách hàng nhận 2 email

Đây là lý do phải thiết kế:

Idempotency
6. Giải pháp Redis Idempotency

Redis Key:

email_sent:{eventId}

Ví dụ:

email_sent:e4f5d9a1
Luồng xử lý
Kafka Event
      |
      v
Check Redis
      |
      +-- Exists?
      |      |
      |      +--> YES
      |             Skip
      |
      +--> NO
               |
               v
         Send Email
               |
               v
         Save Redis Key
               |
               v
          Commit Offset
Chi tiết từng bước
Event nhận được
{
  "eventId":"evt-123",
  "orderId":"ORD-999",
  "email":"user@test.com"
}
Redis kiểm tra
GET email_sent:evt-123

Nếu tồn tại:

Already Processed

Bỏ qua.

Chưa tồn tại

Gửi email:

Order Confirmation

Thành công.

Ghi Redis
SET email_sent:evt-123 1 EX 2592000

TTL:

30 ngày
Commit Offset
commitSync()

Lúc này event được đánh dấu hoàn thành.

7. Pseudocode
while (true) {

    ConsumerRecord record = kafka.poll();

    String eventId = record.eventId();

    String key = "email_sent:" + eventId;

    if (redis.exists(key)) {

        consumer.commitSync();

        continue;
    }

    try {

        emailService.send(record);

        redis.set(
            key,
            "1",
            Duration.ofDays(30)
        );

        consumer.commitSync();

    } catch (Exception ex) {

        log.error("Send email failed", ex);

        // no commit
        // Kafka sẽ retry

    }
}
8. Tối ưu hơn với SETNX

Tránh race condition.

Không dùng:

GET
↓
SEND
↓
SET

Vì có thể:

Consumer A
Consumer B

cùng xử lý.

Nên dùng:

SET key value NX EX 2592000

Tương đương:

Boolean acquired =
 redis.setIfAbsent(
      key,
      "PROCESSING",
      Duration.ofDays(30)
 );

Nếu:

TRUE

→ được quyền xử lý.

Nếu:

FALSE

→ event đã được xử lý hoặc đang xử lý.

9. TTL nên là bao nhiêu?

Không có con số cố định.

Thông thường:

Event	TTL
Email Confirmation	30 ngày
Payment Event	90 ngày
Financial Event	180 ngày
Audit Event	1 năm+

Đối với SpeedyCart:

30 - 90 ngày

là hợp lý.

Nếu retention Kafka:

7 ngày

TTL nên:

>= retention Kafka

để chống replay ngoài ý muốn.

10. Các Edge Cases cần lưu ý
Case 1

Email gửi thành công

Redis chưa ghi

Service crash

SEND EMAIL ✓

REDIS ✗

OFFSET ✗

Restart:

Kafka replay

Email bị gửi lại.

Khắc phục

Dùng Outbox/Inbox Pattern hoặc trạng thái PROCESSING/DONE.

Case 2

Redis mất dữ liệu

Redis Restart

Mọi key idempotency biến mất.

Kafka replay:

Email gửi lại
Khắc phục

Redis Persistence:

AOF
RDB
Replication
Case 3

TTL hết hạn

Key expired

Sau đó Kafka replay event cũ.

Email gửi lại.

Khắc phục

TTL > Kafka Retention.

Case 4

Consumer Rebalance

Consumer A
↓
Crash
↓
Consumer B

Kafka giao lại partition.

Idempotency key vẫn giúp tránh duplicate.

11. Exactly-Once Effect ở tầng ứng dụng

Đây là điểm rất nhiều kỹ sư hiểu nhầm.

Kafka EOS (Exactly Once Semantics):

Không đồng nghĩa
với Email chỉ gửi đúng 1 lần

Bởi vì:

Kafka
Redis
SMTP Server

là 3 hệ thống khác nhau.

Kiến trúc khuyến nghị
Kafka
   |
   v
Email Consumer
   |
   +--> Idempotency Store
   |         (Redis)
   |
   +--> Email Provider

Flow:

1. Consume Event

2. SETNX(email_sent:eventId)

3. Nếu thất bại
      -> skip

4. Send Email

5. Mark DONE

6. Commit Offset
Phiên bản Production-Grade

Thay vì chỉ:

email_sent:eventId = 1

lưu trạng thái:

email_sent:eventId

PROCESSING
DONE
FAILED

Ví dụ:

email_sent:evt-123 = PROCESSING

Sau khi gửi thành công:

email_sent:evt-123 = DONE

Kiến trúc:

Kafka
   |
   v
Email Consumer
   |
   +--> Redis Idempotency
   |
   +--> SMTP Provider
   |
   +--> Offset Commit

Mô hình này không tạo ra Exactly-Once Delivery tuyệt đối (vì email là hệ thống bên ngoài), nhưng tạo ra Exactly-Once Effect ở tầng ứng dụng: dù Kafka có redeliver bao nhiêu lần, mỗi eventId chỉ dẫn đến một kết quả nghiệp vụ hợp lệ là một email xác nhận được ghi nhận là đã gửi.

ROLE

Bạn là Senior Java Developer, Spring Boot Expert và Kafka Specialist.

OBJECTIVE

Hãy áp dụng phương pháp Chain of Thought (CoT) theo các bước:

Bước 1:
Phân tích yêu cầu nghiệp vụ.

Bước 2:
Xác định các failure scenarios.

Bước 3:
Thiết kế kiến trúc lớp.

Bước 4:
Sinh mã nguồn hoàn chỉnh.

TECH STACK
Java 21
Spring Boot 3.x
Spring Kafka
Spring Data Redis
Lombok
BUSINESS RULE

Consumer nhận:

OrderCompletedEvent

Thuộc tính:

eventId
orderId
customerEmail

Yêu cầu:

Sử dụng @KafkaListener.
Trước khi gửi email:

Kiểm tra Redis Key:

email_sent:{eventId}

Nếu key tồn tại:
Log duplicate event.
Không gửi email.
Nếu key chưa tồn tại:
Gửi email.
Lưu Redis Key.
Nếu Mail Server lỗi:
Retry tối đa 3 lần.
Sau 3 lần thất bại:
Publish sang DLQ.
Sử dụng logging với:

@Slf4j

Thiết kế các lớp:
OrderEventListener
EmailService
RedisIdempotencyService
KafkaRetryConfig
OUTPUT FORMAT
Phân tích từng bước.
Class Diagram ASCII.
Source code đầy đủ.
Giải thích retry mechanism.
Giải thích DLQ flow.
Best Practices Production.
Bước 1: Phân tích yêu cầu nghiệp vụ
Input Event
OrderCompletedEvent
eventId
orderId
customerEmail
Luồng nghiệp vụ
Kafka Event
      |
      v
Check Redis Idempotency
      |
      +--> Exists
      |       |
      |       +--> Log Duplicate
      |       +--> Skip
      |
      +--> Not Exists
              |
              v
         Send Email
              |
              +--> Success
              |        |
              |        +--> Save Redis Key
              |
              +--> Fail
                       |
                       +--> Retry 3 times
                               |
                               +--> Still Fail
                                         |
                                         +--> Publish DLQ
Bước 2: Failure Scenarios
Scenario 1

Email gửi thành công.

Redis ghi thành công.

SUCCESS
Scenario 2

Duplicate Event

Kafka redelivery:

eventId = evt-100

Redis:

email_sent:evt-100

đã tồn tại.

SKIP
Scenario 3

SMTP Timeout

Send Email
     ↓
Timeout

Kafka Retry.

Scenario 4

SMTP Down hoàn toàn

Retry #1
Retry #2
Retry #3

vẫn thất bại.

DLQ
Scenario 5

Consumer Crash

Consume
↓
Crash

Kafka re-deliver.

Redis Idempotency xử lý duplicate.

Bước 3: Thiết kế kiến trúc lớp
Class Diagram
+----------------------+
| OrderEventListener   |
+----------------------+
| onMessage()          |
+----------+-----------+
           |
           |
           v

+----------------------+
| RedisIdempotencySvc  |
+----------------------+
| exists()             |
| markProcessed()      |
+----------------------+

           |
           |
           v

+----------------------+
| EmailService         |
+----------------------+
| sendOrderEmail()     |
+----------------------+

           |
           |
           v

+----------------------+
| KafkaRetryConfig     |
+----------------------+
| retryTopic()         |
| dlqTopic()           |
+----------------------+
Bước 4: Source Code
OrderCompletedEvent
package com.speedycart.event;

import lombok.Builder;
import lombok.Data;

@Data
@Builder
public class OrderCompletedEvent {

    private String eventId;

    private String orderId;

    private String customerEmail;
}
RedisIdempotencyService
package com.speedycart.service;

import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;

@Service
@RequiredArgsConstructor
public class RedisIdempotencyService {

    private static final String PREFIX = "email_sent:";

    private static final Duration TTL = Duration.ofDays(30);

    private final StringRedisTemplate redisTemplate;

    public boolean isAlreadyProcessed(String eventId) {

        return Boolean.TRUE.equals(
                redisTemplate.hasKey(PREFIX + eventId)
        );
    }

    public void markProcessed(String eventId) {

        redisTemplate.opsForValue().set(
                PREFIX + eventId,
                "DONE",
                TTL
        );
    }
}
EmailService
package com.speedycart.service;

import com.speedycart.event.OrderCompletedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.mail.MailException;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class EmailService {

    private final JavaMailSender mailSender;

    public void sendOrderEmail(OrderCompletedEvent event) {

        log.info(
                "Sending confirmation email for order={}",
                event.getOrderId()
        );

        SimpleMailMessage mail = new SimpleMailMessage();

        mail.setTo(event.getCustomerEmail());

        mail.setSubject("Order Confirmation");

        mail.setText(
                "Your order "
                        + event.getOrderId()
                        + " has been completed."
        );

        mailSender.send(mail);

        log.info(
                "Email sent successfully order={}",
                event.getOrderId()
        );
    }
}
OrderEventListener
package com.speedycart.listener;

import com.speedycart.event.OrderCompletedEvent;
import com.speedycart.service.EmailService;
import com.speedycart.service.RedisIdempotencyService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.retry.annotation.Backoff;
import org.springframework.retry.annotation.Retryable;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class OrderEventListener {

    private final EmailService emailService;

    private final RedisIdempotencyService idempotencyService;

    @KafkaListener(
            topics = "order-completed",
            groupId = "email-service-group"
    )
    @Retryable(
            retryFor = Exception.class,
            maxAttempts = 3,
            backoff = @Backoff(
                    delay = 2000,
                    multiplier = 2
            )
    )
    public void onMessage(OrderCompletedEvent event) {

        log.info(
                "Received OrderCompletedEvent eventId={}",
                event.getEventId()
        );

        if (idempotencyService.isAlreadyProcessed(
                event.getEventId()
        )) {

            log.warn(
                    "Duplicate event detected eventId={}",
                    event.getEventId()
            );

            return;
        }

        emailService.sendOrderEmail(event);

        idempotencyService.markProcessed(
                event.getEventId()
        );

        log.info(
                "Event processed eventId={}",
                event.getEventId()
        );
    }
}
KafkaRetryConfig

Spring Kafka Production thường dùng Retry Topic + DLQ thay vì Spring Retry đơn thuần.

package com.speedycart.config;

import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaRetryTopic;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.DltStrategy;

@Configuration
@EnableKafkaRetryTopic
public class KafkaRetryConfig {
}
Listener với Retry Topic + DLQ

Đây là cách Production-grade hơn.

@RetryableTopic(
        attempts = "3",
        backoff = @Backoff(
                delay = 2000,
                multiplier = 2.0
        ),
        dltStrategy = DltStrategy.ALWAYS_RETRY_ON_ERROR,
        autoCreateTopics = "true"
)
@KafkaListener(
        topics = "order-completed",
        groupId = "email-service-group"
)
public void onMessage(OrderCompletedEvent event) {

    ...
}
DLQ Consumer
package com.speedycart.listener;

import com.speedycart.event.OrderCompletedEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class EmailDltListener {

    @DltHandler
    public void processDlt(OrderCompletedEvent event) {

        log.error(
                "Message moved to DLQ eventId={} orderId={}",
                event.getEventId(),
                event.getOrderId()
        );

        // Alert
        // Monitoring
        // Ticket creation
    }
}
Retry Mechanism hoạt động như thế nào?

Giả sử SMTP bị timeout.

Lần 1:

order-completed
        ↓
send mail
        ↓
FAIL

Kafka publish sang:

order-completed-retry-0

Lần 2

retry-0
   ↓
FAIL

Kafka publish:

order-completed-retry-1

Lần 3

retry-1
   ↓
FAIL

Kafka publish:

order-completed-retry-2

Tiếp tục lỗi:

retry-2
   ↓
FAIL

Kafka publish:

order-completed-dlt
DLQ Flow
+--------------------+
| order-completed    |
+---------+----------+
          |
          v

     Email Service
          |
          +--> Success
          |
          +--> Fail
                   |
                   v

     order-completed-retry-0
                   |
                   v

     order-completed-retry-1
                   |
                   v

     order-completed-retry-2
                   |
                   v

     order-completed-dlt
Best Practices Production
1. Dùng SETNX thay vì hasKey()

Code hiện tại:

if(hasKey())

có race condition.

Nên:

Boolean acquired =
 redisTemplate.opsForValue()
     .setIfAbsent(
          key,
          "PROCESSING",
          Duration.ofDays(30)
     );

Atomic hơn.

2. Trạng thái PROCESSING / DONE

Thay vì:

email_sent:eventId = DONE

nên:

PROCESSING
DONE
FAILED

Giúp recovery dễ hơn.

3. TTL

Khuyến nghị:

30 - 90 ngày

hoặc lớn hơn Kafka retention.

4. Không commit offset thủ công trước khi gửi mail

Sai:

Commit Offset
↓
Send Email

Nếu crash:

Email bị mất

Đúng:

Send Email
↓
Save Idempotency
↓
Commit Offset
5. Monitoring

Theo dõi:

consumer_lag
retry_count
dlq_count
email_success_rate
smtp_timeout_rate
6. Production-Grade Architecture
Kafka
   |
   v
OrderEventListener
   |
   +----------------------+
   |                      |
   v                      v

Redis Idempotency    Retry Topic
   |                      |
   v                      |
Email Service             |
   |                      |
   +------FAIL------------+
           |
           v
         DLQ

Thiết kế này cung cấp:

At-Least-Once Delivery từ Kafka
Idempotent Processing bằng Redis
Retry tự động 3 lần
Dead Letter Queue cho lỗi không phục hồi
Exactly-Once Effect ở tầng nghiệp vụ gửi email.