package media

import (
	"strconv"
	"strings"
)

var errBadRange = resolveErrBadRange()

// resolveErrBadRange 只是一个占位:Range 解析错误统一映射到 416,
// 不需要暴露具体原因(避免把「你猜的区间越界了」和「格式不对」区分开)。
func resolveErrBadRange() error {
	return ErrRangeNotSatisfiable
}

// parseRange 解析单段 Range 头(media 只支持单段,多段用 200 全量回退)。
//
// 返回 (start, length, partial, err):
//   - 没有 Range 头:partial=false,按整对象返回 200;
//   - 合法区间:partial=true,返回 206 + Content-Range;
//   - 越界/语法错误:err=ErrRangeNotSatisfiable,调用方回 416。
//
// 支持三种形式:bytes=start-end、bytes=start-、bytes=-suffix。
// 多段 Range(bytes=a-b,c-d)不支持:media 的场景是单个图片/视频,
// 多段只会增加边界解析的复杂度,200 全量是合法回退。
func parseRange(header string, size int64) (start, length int64, partial bool, err error) {
	if header == "" {
		return 0, 0, false, nil
	}
	const prefix = "bytes="
	if !strings.HasPrefix(header, prefix) {
		return 0, 0, false, errBadRange
	}
	spec := strings.TrimSpace(header[len(prefix):])
	if spec == "" || strings.Contains(spec, ",") {
		return 0, 0, false, errBadRange
	}
	parts := strings.SplitN(spec, "-", 2)
	if len(parts) != 2 {
		return 0, 0, false, errBadRange
	}
	if parts[0] == "" {
		// bytes=-N:最后 N 字节(客户端拿文件尾部的元数据)。
		n, perr := strconv.ParseInt(parts[1], 10, 64)
		if perr != nil || n <= 0 {
			return 0, 0, false, errBadRange
		}
		if n > size {
			n = size
		}
		return size - n, n, true, nil
	}
	s, perr := strconv.ParseInt(parts[0], 10, 64)
	if perr != nil || s < 0 || s >= size {
		return 0, 0, false, errBadRange
	}
	if parts[1] == "" {
		return s, size - s, true, nil
	}
	e, perr := strconv.ParseInt(parts[1], 10, 64)
	if perr != nil || e < s {
		return 0, 0, false, errBadRange
	}
	if e >= size {
		e = size - 1
	}
	return s, e - s + 1, true, nil
}
