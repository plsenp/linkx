import 'dart:convert';

/// TLS 配置。`webpkiRoots=true` 用内置 Mozilla 根;私有 CA 用 [caPem] 追加。
class LinkxTlsConfig {
  const LinkxTlsConfig({
    this.webpkiRoots = true,
    this.caPem,
    this.insecureSkipVerify = false,
  });

  final bool webpkiRoots;
  final String? caPem;

  /// **仅 debug 构建**:跳过证书链/主机名校验。生产与 release 包不得使用。
  final bool insecureSkipVerify;

  Map<String, Object?> toJson() => {
        'webpki_roots': webpkiRoots,
        if (caPem != null) 'ca_pem': caPem,
        if (insecureSkipVerify) 'insecure_skip_verify': true,
      };

  @override
  String toString() => 'LinkxTlsConfig(webpkiRoots: $webpkiRoots, '
      'caPem: ${caPem == null ? 'no' : 'yes'}, '
      'insecureSkipVerify: $insecureSkipVerify)';
}

/// 企业 HTTP CONNECT 代理(仅 `http://` + Basic)。
class LinkxProxyConfig {
  const LinkxProxyConfig({
    required this.url,
    this.username,
    this.password,
    this.noProxy = const [],
  });

  final String url;
  final String? username;
  final String? password;
  final List<String> noProxy;

  Map<String, Object?> toJson() => {
        'url': url,
        if (username != null) 'username': username,
        if (password != null) 'password': password,
        if (noProxy.isNotEmpty) 'no_proxy': noProxy,
      };
}

/// 连接配置。`tls == null` 是明文(仅内网联调);`proxy == null` 是直连。
class LinkxConfig {
  const LinkxConfig({
    required this.host,
    required this.port,
    this.device = 'linkx-dart',
    this.tls,
    this.proxy,
    this.storePath,
  });

  final String host;
  final int port;
  final String device;
  final LinkxTlsConfig? tls;
  final LinkxProxyConfig? proxy;

  /// 本地消息库(SQLite)文件路径。null = 不落库,StoreCmd 会转交给宿主。
  ///
  /// 路径由宿主决定(桌面一般是应用数据目录);目录不存在会自动创建。
  final String? storePath;

  bool get needsJsonConfig =>
      tls != null || proxy != null || storePath != null;

  /// 传给 `linkx_client_new_with_config` 的 JSON。
  String toJson() => jsonEncode({
        'host': host,
        'port': port,
        'device': device,
        if (tls != null) 'tls': tls!.toJson(),
        if (proxy != null) 'proxy': proxy!.toJson(),
        if (storePath != null) 'store': {'path': storePath},
      });

  @override
  String toString() =>
      'LinkxConfig($host:$port, device: $device, tls: ${tls != null}, '
      'proxy: ${proxy != null}, store: ${storePath != null})';
}
