package org.example.kafka;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class BasicConsumer {
    public static void main(String[] args) {
        // 1. 配置消费者参数
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        // 消费者组ID（核心！同一组的消费者会分摊消费分区，不同组可重复消费）
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "test-group-1");
        // 键的反序列化器（将字节数组转回String）
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        // 值的反序列化器
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        // 自动提交offset（默认true，这里显式写出）
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        // 自动提交offset的间隔（每5000毫秒提交一次）
        props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, "5000");
        // 首次消费位置：earliest（从最早消息开始），latest（从最新消息开始）
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        // 2. 创建消费者实例（注意：KafkaConsumer不是线程安全的，不能多线程共享）
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            // 3. 订阅主题（可以订阅多个，这里只订阅test-topic）
            consumer.subscribe(Collections.singletonList("test-topic"));

            // 4. 循环消费消息（消费者需要持续运行监听新消息）
            while (true) {
                // 拉取消息：超时时间1秒（若没消息，1秒后返回空）
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                // 遍历消息
                records.forEach(record -> {
                    System.out.printf(
                            "消费到消息：主题=%s，分区=%d，offset=%d，键=%s，值=%s%n",
                            record.topic(),
                            record.partition(),  // 分区号（我们创建的主题只有1个分区）
                            record.offset(),     // 消息在分区中的偏移量（唯一标识）
                            record.key(),
                            record.value()
                    );
                });
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}