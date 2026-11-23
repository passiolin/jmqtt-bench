package backend

// 数据面 JSON 契约的编解码, 与 broker 侧 ClusterRecords 对齐(零 Kafka header):
//   - 上行(broker → Kafka): {"username","topic","timestamp","qos","payload"(UTF-8 文本),"node","clientid"}
//   - 下行(后台 → broker): {"topic","qos","payload"(UTF-8 文本)}; key 仅用于分区

import (
	"encoding/json"
	"strconv"

	"github.com/twmb/franz-go/pkg/kgo"
)

// uplinkMessage 上行 JSON 中 bench 需要的字段。
type uplinkMessage struct {
	Topic   string `json:"topic"`
	Payload string `json:"payload"` // UTF-8 文本(payload 本身是设备信封 JSON 字符串)
}

// decodeUplink 解析 broker 产出的上行 JSON; 非法或缺字段返回 false。
func decodeUplink(rec *kgo.Record) (*uplinkMessage, bool) {
	var m uplinkMessage
	if err := json.Unmarshal(rec.Value, &m); err != nil {
		return nil, false
	}
	if m.Topic == "" || m.Payload == "" {
		return nil, false
	}
	return &m, true
}

// downlinkRecord 构造下行 JSON 记录: {"topic","qos","payload"(UTF-8 文本)}, 零 header;
// key 仅用于分区(取设备标识, 保序)。
func downlinkRecord(kafkaTopic, mqttTopic, did string, payload []byte) *kgo.Record {
	return &kgo.Record{
		Topic: kafkaTopic,
		Key:   []byte(did),
		Value: downlinkJSON(mqttTopic, 1, payload),
	}
}

// downlinkJSON 手工编码 {"topic","qos","payload"}: 字段受控, 避免 encoding/json 反射开销。
func downlinkJSON(topic string, qos int, payload []byte) []byte {
	b := make([]byte, 0, len(topic)+len(payload)+48)
	b = append(b, `{"topic":"`...)
	b = appendJSONString(b, topic)
	b = append(b, `","qos":`...)
	b = strconv.AppendInt(b, int64(qos), 10)
	b = append(b, `,"payload":"`...)
	b = appendJSONString(b, string(payload))
	b = append(b, `"}`...)
	return b
}

// appendJSONString 把 s 作为 JSON 字符串值写入(转义 "、\ 与控制字符)。
func appendJSONString(dst []byte, s string) []byte {
	const hex = "0123456789abcdef"
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '"':
			dst = append(dst, '\\', '"')
		case c == '\\':
			dst = append(dst, '\\', '\\')
		case c < 0x20:
			dst = append(dst, '\\', 'u', '0', '0', hex[c>>4], hex[c&0xF])
		default:
			dst = append(dst, s[i])
		}
	}
	return dst
}
