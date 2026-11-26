import 'package:linkx/linkx.dart';
import 'package:test/test.dart';

/// 群操作编码:与服务端 gateway.ConvOpRequest 的线格式逐字节对齐。
///
/// ConvOpRequest 是 oneof:create=1 / add=2 / remove=3 / dissolve=4 /
/// update_info=8。客户端 SDK 只构造字节,语义由服务端判定。
void main() {
  test('建群:create+conv+name', () {
    expect(LinkxConvOp.create(conv: 'g:1', name: 'x'), [
      10, 8, // field1(create), len 8
      10, 3, 103, 58, 49, // conv = "g:1"
      18, 1, 120, // name = "x"
    ]);
  });

  test('加人:add+conv+uid', () {
    expect(LinkxConvOp.add(conv: 'g:1', uid: 10000002), [
      18, 10, // field2(add), len 10
      10, 3, 103, 58, 49, // conv = "g:1"
      16, 130, 173, 226, 4, // uid = 10000002(varint)
    ]);
  });

  test('踢人/退群:remove 与 leave 等价', () {
    expect(LinkxConvOp.remove(conv: 'g:1', uid: 7),
        LinkxConvOp.leave(conv: 'g:1', selfUid: 7));
    expect(LinkxConvOp.remove(conv: 'g:1', uid: 7), [
      26, 7, // field3(remove)
      10, 3, 103, 58, 49,
      16, 7,
    ]);
  });

  test('解散:dissolve', () {
    expect(LinkxConvOp.dissolve(conv: 'g:1'), [34, 5, 10, 3, 103, 58, 49]);
  });

  test('改资料:update_info 只写传了的字段', () {
    final onlyName = LinkxConvOp.updateInfo(conv: 'g:1', name: '新名字');
    expect(onlyName, [
      66, 16, // field8(update_info), len 16
      10, 3, 103, 58, 49, // conv
      18, 9, 230, 150, 176, 229, 144, 141, 229, 173, 151, // name = "新名字"
    ]);
    // 没传公告:inner 里不应出现 field4(0x22)开头的字符串字段。
    final cleared = LinkxConvOp.updateInfo(conv: 'g:1', announcement: '');
    expect(cleared, [
      66, 7,
      10, 3, 103, 58, 49,
      34, 0, // announcement = ""(显式空串,表示清空)
    ]);
  });
}
