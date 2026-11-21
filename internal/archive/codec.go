package archive

import (
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/klauspost/compress/zstd"

	"github.com/plsenp/linkx/internal/seqmsg"
)

// 两种压缩格式,不是一个疏忽:
//
//   - 归档对象用 zstd。它要在对象存储里躺 5 年,压缩率直接换成账单;
//     zstd 由 franz-go 的传递依赖 klauspost/compress 提供,不新增模块。
//   - 导出对象用 gzip。它是给客户端解压的,而 gzip 在移动端、浏览器、
//     各个语言的标准库里都是白送的,zstd 不是。导出对象只活 24 小时,
//     压缩率差异无所谓。
//
// 内部存储优化压缩率,对外交付优化可解码性。

// record 是对象里的一行。
//
// 不复用 seqmsg.Message:那个结构带 raw_offset 之类的内部字段,写进冷存储
// 等于把它们变成跨版本的事实协议。这里只留客户端需要的东西。
type record struct {
	Seq    int64  `json:"seq"`
	Sender int64  `json:"sender"`
	Kind   string `json:"kind,omitempty"`
	Body   []byte `json:"body"` // encoding/json 编成 base64
	TS     int64  `json:"ts"`
}

func toRecord(m seqmsg.Message) record {
	return record{Seq: m.Seq, Sender: m.Sender, Kind: m.Kind, Body: m.Body, TS: m.Ts}
}

func (r record) message() seqmsg.Message {
	return seqmsg.Message{Seq: r.Seq, Sender: r.Sender, Kind: r.Kind, Body: r.Body, Ts: r.TS}
}

// writeJSONL 把消息逐行写进 w,返回写入行数与未压缩字节数。
//
// 用 json.Encoder 而不是手工拼字符串:body 是二进制,转义规则交给标准库,
// 少一个自己写错的空格。
func writeJSONL(w io.Writer, msgs []seqmsg.Message) (rows int, raw int64, err error) {
	enc := json.NewEncoder(w)
	for _, m := range msgs {
		r := toRecord(m)
		if err := enc.Encode(r); err != nil {
			return rows, raw, fmt.Errorf("archive: encode seq %d: %w", m.Seq, err)
		}
		rows++
		raw += int64(len(m.Body)) + 96 // 粗估,只用于日志;精确大小看对象 Stat
	}
	return rows, raw, nil
}

// readJSONL 逐行解码,把每条交给 fn。fn 返回错误时停止。
func readJSONL(r io.Reader, fn func(seqmsg.Message) error) error {
	dec := json.NewDecoder(r)
	for {
		var rec record
		err := dec.Decode(&rec)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("archive: decode: %w", err)
		}
		if err := fn(rec.message()); err != nil {
			return err
		}
	}
}

// newZstdWriter 建一个归档用的压缩 writer。
//
// 并发度设 1:归档是 I/O 密集(对象存储往返),不是 CPU 密集,多开压缩
// goroutine 只会让内存曲线难看。真要提压缩速度,调 level 更直接。
func newZstdWriter(w io.Writer) (*zstd.Encoder, error) {
	return zstd.NewWriter(w, zstd.WithEncoderConcurrency(1))
}

// newGzipWriter 建一个导出用的压缩 writer。
func newGzipWriter(w io.Writer) *gzip.Writer {
	return gzip.NewWriter(w)
}
