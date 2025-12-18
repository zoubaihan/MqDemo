package org.example.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.math.BigInteger;
import java.util.Properties;
import org.apache.commons.lang3.StringUtils;

public class BasicProducer {
    public static void main(String[] args) {
        String fid = "a986c893f2bb69d421084b5885e4867b";
        BigInteger fidHigh = md5ToHigh(fid);
        BigInteger fidLow = md5ToLow(fid);
        System.out.println("fidHigh: " + fidHigh + ", fidLow: " + fidLow);
        // 1. 配置生产者参数（核心参数必须正确）
        Properties props = new Properties();
        // Kafka集群地址（填你Docker中Kafka的可访问地址）
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        // 键的序列化器（将String类型的键转为字节数组）
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        // 值的序列化器（同上，Kafka只接受字节数组）
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        // 可靠性配置：1表示Leader分区确认收到即可（本地测试用，生产环境可能用"all"）
        props.put(ProducerConfig.ACKS_CONFIG, "1");

        // 2. 创建生产者实例（注意：KafkaProducer是线程安全的，可全局复用）
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            // 3. 发送3条消息（键为"msg-1"，值为具体内容）
            for (int i = 0; i < 3; i++) {
                // 创建消息对象：参数分别为主题名、键、值
                ProducerRecord<String, String> record = new ProducerRecord<>(
                        "test-topic",
                        "msg-" + i,  // 键：用于分区路由（相同键的消息进入同一分区）
                        "这是第" + (i+1) + "条测试消息"  // 值：实际要发送的内容
                );
                // 同步发送：send()返回Future，调用get()等待结果（会阻塞当前线程）
                producer.send(record).get();
                System.out.println("已发送消息：" + record.value());
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
    /**
     * 32位fid 高位16位转十进制存储
     *
     * @param md5
     * @return
     */
    public static BigInteger md5ToHigh(String md5) {
        if (StringUtils.isBlank(md5) || md5.length() != 32) {
            System.out.println("md5 is blank or length not 32");
        }
        return new BigInteger(md5.substring(0, 16), 16);
    }

    /**
     * 32位fid 低位16位转十进制存储
     *
     * @param md5
     * @return
     */
    public static BigInteger md5ToLow(String md5) {
        if (StringUtils.isBlank(md5) || md5.length() != 32) {
            System.out.println("md5 is blank or length not 32");
        }
        return new BigInteger(md5.substring(16), 16);
    }
}