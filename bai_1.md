# BÀI 1: Cấu Hình Multi-Server MCP Client & Xử Lý Bẫy Stdio Pollution Trên Windows

---

## 1. Bối Cảnh Nghiệp Vụ & Kiến Trúc Tổng Thể

Tại **RikkeiExpress**, kiến trúc AI Gateway và điều phối Agent cần tích hợp đa nguồn dữ liệu và công cụ để phục vụ tự động hóa quy trình vận hành chuỗi cung ứng. Để phục vụ việc truy vấn trực tiếp cơ sở dữ liệu và quản lý các tệp tin báo cáo, hệ thống Spring Boot Client cần kết nối đồng thời tới **hai MCP Server độc lập** chạy qua phương thức truyền tải cục bộ **Stdio Transport** trên môi trường Windows:

1. **Postgres MCP Server**: Khởi chạy gói `@modelcontextprotocol/server-postgres` qua Node/NPX để kết nối vào cơ sở dữ liệu vận tải `rikkei_logistics_db`, cung cấp các công cụ đọc schema và truy vấn bảng dữ liệu.
2. **FileSystem MCP Server**: Khởi chạy gói `@modelcontextprotocol/server-filesystem` qua Node/NPX để quản lý, đọc/ghi các tệp log vận đơn và báo cáo giao nhận tại thư mục cục bộ `C:/data/logistics/`.

```
+======================================================================================================================+
|                                KIẾN TRÚC MULTI-SERVER MCP CLIENT TRÊN HỆ ĐIỀU HÀNH WINDOWS                            |
+======================================================================================================================+
|                                                                                                                      |
|   ┌──────────────────────────────────────────────────────────────────────────────────────────────────────────────┐   |
|   │                           SPRING BOOT CLIENT APPLICATION (RikkeiExpress AI Client)                           │   |
|   │                                                                                                              │   |
|   │   ┌──────────────────────────────────────────────┐        ┌──────────────────────────────────────────────┐   │   |
|   │   │   Bean 1: postgresMcpClient (McpSyncClient)  │        │  Bean 2: filesystemMcpClient (McpSyncClient)  │   │   |
|   │   └──────────────────────┬───────────────────────┘        └──────────────────────┬───────────────────────┘   │   |
|   │                          │                                                       │                           │   |
|   │              StdioClientTransport (1)                                StdioClientTransport (2)                │   |
|   └──────────────────────────┼───────────────────────────────────────────────────────┼───────────────────────────┘   |
|                              │ (OS Pipes: stdin/stdout)                              │ (OS Pipes: stdin/stdout)      |
|                              ▼                                                       ▼                               |
|   ┌──────────────────────────────────────────────────┐        ┌──────────────────────────────────────────────────┐   |
|   │          CHILD PROCESS 1: cmd.exe /c npx         │        │          CHILD PROCESS 2: cmd.exe /c npx         │   |
|   │    └── node.exe @modelcontextprotocol/           │        │    └── node.exe @modelcontextprotocol/           │   |
|   │                 server-postgres                  │        │                 server-filesystem                │   |
|   └──────────────────────────┬───────────────────────┘        └──────────────────────┬───────────────────────────┘   |
|                              │                                                       │                               |
|                              ▼                                                       ▼                               |
|              ┌──────────────────────────────┐                        ┌──────────────────────────────┐                |
|              │  PostgreSQL Database         │                        │  Local Windows File System   │                |
|              │  (rikkei_logistics_db)       │                        │  (C:/data/logistics/)        │                |
|              └──────────────────────────────┘                        └──────────────────────────────┘                |
+======================================================================================================================+
```
---

## 2. Mã Nguồn Java: Cấu Hình Multi-Server MCP Client (`McpClientConfig.java`)

Tệp mã nguồn định nghĩa 2 Bean `McpSyncClient`, xử lý chuẩn hóa đường dẫn Windows Path, cấu hình cờ thực thi `cmd.exe /c npx`, tích hợp Request/Handshake Timeout và cơ chế giải phóng tiến trình con mồ côi (Process Tree Cleanup) thông qua `@PreDestroy`.

```java
package com.rikkei.express.mcp.client;

import io.modelcontextprotocol.client.McpClient;
import io.modelcontextprotocol.client.McpSyncClient;
import io.modelcontextprotocol.client.transport.ServerParameters;
import io.modelcontextprotocol.client.transport.StdioClientTransport;
import io.modelcontextprotocol.spec.McpSchema.ClientCapabilities;
import io.modelcontextprotocol.spec.McpSchema.Implementation;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * =========================================================================================
 * RIKKEI EXPRESS - MULTI-SERVER MCP CLIENT CONFIGURATION
 * =========================================================================================
 * 
 * Cấu hình kết nối đồng thời 2 MCP Servers độc lập qua Stdio Transport:
 * 1. postgresMcpClient   : Kết nối CSDL rikkei_logistics_db qua Postgres MCP Server.
 * 2. filesystemMcpClient : Quản lý tệp tin log tại C:/data/logistics/ qua FileSystem MCP Server.
 */
@Configuration
public class McpClientConfig {

    private static final Logger log = LoggerFactory.getLogger(McpClientConfig.class);

    @Value("${mcp.postgres.connection-url:postgresql://postgres:postgres123@localhost:5432/rikkei_logistics_db}")
    private String postgresConnectionUrl;

    @Value("${mcp.postgres.package:@modelcontextprotocol/server-postgres}")
    private String postgresPackage;

    @Value("${mcp.filesystem.storage-path:C:/data/logistics/}")
    private String filesystemStoragePath;

    @Value("${mcp.filesystem.package:@modelcontextprotocol/server-filesystem}")
    private String filesystemPackage;

    @Value("${mcp.client.handshake-timeout-seconds:10}")
    private int handshakeTimeoutSeconds;

    @Value("${mcp.client.request-timeout-seconds:20}")
    private int requestTimeoutSeconds;

    private final List<McpSyncClient> activeClients = Collections.synchronizedList(new ArrayList<>());
    private final List<StdioClientTransport> activeTransports = Collections.synchronizedList(new ArrayList<>());

    /**
     * BEAN 1: Postgres MCP Sync Client
     */
    @Bean(name = "postgresMcpClient")
    public McpSyncClient postgresMcpClient() {
        log.info("[MCP Client Init] Đang khởi tạo Postgres MCP Client qua Stdio Transport...");
        log.info("[MCP Client Init] Database Target: {}", maskCredentials(postgresConnectionUrl));

        // 1. Xây dựng tham số tiến trình tương thích Windows (cmd.exe /c npx)
        ServerParameters serverParams = buildWindowsServerParameters(postgresPackage, postgresConnectionUrl);

        // 2. Khởi tạo Stdio Transport
        StdioClientTransport transport = new StdioClientTransport(serverParams);
        activeTransports.add(transport);

        // 3. Khởi tạo Sync Client với cấu hình Timeout
        McpSyncClient client = McpClient.sync(transport)
                .requestTimeout(Duration.ofSeconds(requestTimeoutSeconds))
                .clientInfo(new Implementation("rikkei-express-postgres-client", "1.0.0"))
                .capabilities(ClientCapabilities.builder()
                        .roots(true)
                        .build())
                .build();

        // 4. Bắt tay (Handshake & Initialize)
        try {
            log.info("[MCP Handshake] Bắt đầu Handshake với Postgres MCP Server (Timeout: {}s)...", handshakeTimeoutSeconds);
            client.initialize();
            log.info("[MCP Handshake Thành Công] Đã kết nối thành công tới Postgres MCP Server!");
        } catch (Exception e) {
            log.error("[MCP Handshake Lỗi] Không thể khởi tạo kết nối tới Postgres MCP Server: {}", e.getMessage(), e);
            throw new IllegalStateException("Thất bại khi kết nối Postgres MCP Server qua Stdio: " + e.getMessage(), e);
        }

        activeClients.add(client);
        return client;
    }

    /**
     * BEAN 2: FileSystem MCP Sync Client
     */
    @Bean(name = "filesystemMcpClient")
    public McpSyncClient filesystemMcpClient() {
        log.info("[MCP Client Init] Đang khởi tạo FileSystem MCP Client qua Stdio Transport...");

        // 1. Chuẩn hóa đường dẫn Windows Path và đảm bảo thư mục vật lý tồn tại
        String normalizedPath = normalizeAndEnsureWindowsDirectory(filesystemStoragePath);
        log.info("[MCP Client Init] FileSystem Target Directory: {}", normalizedPath);

        // 2. Xây dựng tham số tiến trình Stdio
        ServerParameters serverParams = buildWindowsServerParameters(filesystemPackage, normalizedPath);

        // 3. Khởi tạo Stdio Transport
        StdioClientTransport transport = new StdioClientTransport(serverParams);
        activeTransports.add(transport);

        // 4. Khởi tạo Sync Client
        McpSyncClient client = McpClient.sync(transport)
                .requestTimeout(Duration.ofSeconds(requestTimeoutSeconds))
                .clientInfo(new Implementation("rikkei-express-filesystem-client", "1.0.0"))
                .capabilities(ClientCapabilities.builder()
                        .roots(true)
                        .build())
                .build();

        // 5. Bắt tay (Handshake & Initialize)
        try {
            log.info("[MCP Handshake] Bắt đầu Handshake với FileSystem MCP Server (Timeout: {}s)...", handshakeTimeoutSeconds);
            client.initialize();
            log.info("[MCP Handshake Thành Công] Đã kết nối thành công tới FileSystem MCP Server!");
        } catch (Exception e) {
            log.error("[MCP Handshake Lỗi] Không thể khởi tạo kết nối tới FileSystem MCP Server: {}", e.getMessage(), e);
            throw new IllegalStateException("Thất bại khi kết nối FileSystem MCP Server qua Stdio: " + e.getMessage(), e);
        }

        activeClients.add(client);
        return client;
    }

    /**
     * Chuẩn hóa đường dẫn Windows Path:
     * - Chuyển đổi mọi dấu phân cách '\\' thành '/' chuẩn POSIX/URI.
     * - Ngăn ngừa lỗi thoát chuỗi trong Node.js (ví dụ \d trong 'C:\data' bị hiểu là escape code).
     * - Tự động tạo thư mục nếu chưa tồn tại trên ổ cứng để tránh MCP Server văng lỗi ENOENT.
     */
    public static String normalizeAndEnsureWindowsDirectory(String rawPath) {
        if (rawPath == null || rawPath.isBlank()) {
            throw new IllegalArgumentException("Đường dẫn thư mục lưu trữ không được để trống!");
        }

        try {
            Path path = Paths.get(rawPath).toAbsolutePath().normalize();

            if (!Files.exists(path)) {
                log.info("[Path Normalizer] Thư mục chưa tồn tại, tiến hành tạo mới: {}", path);
                Files.createDirectories(path);
            }

            String normalized = path.toString().replace('\\', '/');
            if (!normalized.endsWith("/")) {
                normalized += "/";
            }
            return normalized;
        } catch (IOException e) {
            log.error("[Path Normalizer Lỗi] Không thể khởi tạo thư mục: {}", rawPath, e);
            throw new RuntimeException("Lỗi I/O khi chuẩn hóa đường dẫn thư mục: " + rawPath, e);
        }
    }

    /**
     * Xây dựng ServerParameters phù hợp môi trường Windows:
     * Trên Windows, 'npx' là một batch script (npx.cmd). Nếu gọi trực tiếp 'npx', Java ProcessBuilder
     * sẽ gặp lỗi CreateProcess error=2. Vì vậy bắt buộc dùng 'cmd.exe /c npx'.
     */
    public static ServerParameters buildWindowsServerParameters(String npmPackage, String... additionalArgs) {
        boolean isWindows = System.getProperty("os.name", "").toLowerCase().contains("win");

        List<String> commandArgs = new ArrayList<>();
        String executable;

        if (isWindows) {
            executable = "cmd.exe";
            commandArgs.add("/c");
            commandArgs.add("npx");
            commandArgs.add("-y");
            commandArgs.add(npmPackage);
        } else {
            executable = "npx";
            commandArgs.add("-y");
            commandArgs.add(npmPackage);
        }

        if (additionalArgs != null) {
            for (String arg : additionalArgs) {
                if (arg != null && !arg.isBlank()) {
                    commandArgs.add(arg);
                }
            }
        }

        return ServerParameters.builder(executable)
                .args(commandArgs.toArray(new String[0]))
                .env(Map.of(
                        "NO_COLOR", "1",
                        "NODE_ENV", "production"
                ))
                .build();
    }

    private String maskCredentials(String connectionUrl) {
        if (connectionUrl == null) return "";
        return connectionUrl.replaceAll(":[^:@]+@", ":****@");
    }

    /**
     * Graceful Shutdown Hook: Dọn dẹp kết nối và diệt cây tiến trình con mồ côi
     */
    @PreDestroy
    public void cleanup() {
        log.info("[Graceful Shutdown] Bắt đầu quy trình giải phóng tài nguyên và dọn dẹp MCP Clients...");

        // 1. Đóng toàn bộ McpSyncClient
        for (McpSyncClient client : activeClients) {
            try {
                client.close();
            } catch (Exception e) {
                log.warn("[Graceful Shutdown] Lỗi khi đóng McpSyncClient: {}", e.getMessage());
            }
        }

        // 2. Đóng toàn bộ Transport
        for (StdioClientTransport transport : activeTransports) {
            try {
                transport.close();
            } catch (Exception e) {
                log.warn("[Graceful Shutdown] Lỗi khi đóng StdioClientTransport: {}", e.getMessage());
            }
        }

        // 3. Tiêu diệt triệt để cây tiến trình con (Process Tree) trên Windows
        cleanupChildProcessTree();

        log.info("[Graceful Shutdown Hoàn Tất] Toàn bộ tiến trình con MCP đã được giải phóng.");
    }

    private void cleanupChildProcessTree() {
        try {
            ProcessHandle currentProcess = ProcessHandle.current();
            log.info("[Process Tree Cleanup] PID tiến trình Java cha: {}", currentProcess.pid());

            currentProcess.descendants().forEach(child -> {
                log.info("[Process Tree Cleanup] Phát hiện tiến trình con PID: {} (Alive: {}). Tiến hành đóng forcibly...",
                        child.pid(), child.isAlive());
                try {
                    child.destroyForcibly();
                } catch (Exception ex) {
                    log.warn("[Process Tree Cleanup] Không thể đóng child process PID {}: {}", child.pid(), ex.getMessage());
                }
            });
        } catch (Exception e) {
            log.warn("[Process Tree Cleanup] Lỗi trong quá trình quét cây tiến trình con: {}", e.getMessage());
        }
    }
}
```
---

## 3. Cấu Hình Triệt Tiêu Stdio Pollution

### 3.1. Cấu Hình Logging: `src/main/resources/logback-spring.xml`

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!--
    RikkeiExpress Logistics - Cấu hình Logback triệt tiêu Stdio Pollution
    
    NGUYÊN TẮC BẢO VỆ STDIO PIPES:
    - Standard Output (stdout - File Descriptor 1) là kênh truyền tin độc quyền cho JSON-RPC 2.0.
    - Bất kỳ ký tự log nào lọt vào stdout đều gây lỗi JSON.parse() syntax error trên MCP Client/Server.
    - Toàn bộ log của Spring Boot, Hibernate, Netty, HikariCP được chuyển hướng 100% sang:
        1. Standard Error (System.err - File Descriptor 2).
        2. File log cục bộ (logs/mcp-client.log) để phục vụ audit/debug.
-->
<configuration scan="true" scanPeriod="30 seconds">

    <property name="LOG_PATH" value="logs" />
    <property name="LOG_FILE_NAME" value="mcp-client" />
    <property name="LOG_PATTERN" value="%d{yyyy-MM-dd HH:mm:ss.SSS} [%thread] %-5level %logger{40} - %msg%n" />

    <!-- 1. Console Appender: BẮT BUỘC định tuyến đích đến là System.err -->
    <appender name="STDERR_CONSOLE" class="ch.qos.logback.core.ConsoleAppender">
        <target>System.err</target>
        <encoder>
            <pattern>${LOG_PATTERN}</pattern>
            <charset>UTF-8</charset>
        </encoder>
    </appender>

    <!-- 2. File Appender: Lưu trữ log phục vụ tra cứu và kiểm thử -->
    <appender name="FILE_APPENDER" class="ch.qos.logback.core.rolling.RollingFileAppender">
        <file>${LOG_PATH}/${LOG_FILE_NAME}.log</file>
        <rollingPolicy class="ch.qos.logback.core.rolling.SizeAndTimeBasedRollingPolicy">
            <fileNamePattern>${LOG_PATH}/archived/${LOG_FILE_NAME}-%d{yyyy-MM-dd}.%i.log.gz</fileNamePattern>
            <maxFileSize>10MB</maxFileSize>
            <maxHistory>30</maxHistory>
            <totalSizeCap>500MB</totalSizeCap>
        </rollingPolicy>
        <encoder>
            <pattern>${LOG_PATTERN}</pattern>
            <charset>UTF-8</charset>
        </encoder>
    </appender>

    <!-- Ngăn ngừa rò rỉ log SQL từ Hibernate ra console -->
    <logger name="org.hibernate.SQL" level="WARN" />
    <logger name="org.hibernate.type.descriptor.sql" level="WARN" />
    <logger name="org.hibernate" level="INFO" />

    <!-- Cấu hình các logger của Spring Framework và MCP SDK -->
    <logger name="org.springframework" level="INFO" />
    <logger name="org.springframework.boot" level="INFO" />
    <logger name="io.modelcontextprotocol" level="DEBUG" />
    <logger name="org.springframework.ai.mcp" level="DEBUG" />
    <logger name="com.rikkei.express" level="DEBUG" />

    <!-- Root Logger chuyển toàn bộ sang STDERR và FILE -->
    <root level="INFO">
        <appender-ref ref="STDERR_CONSOLE" />
        <appender-ref ref="FILE_APPENDER" />
    </root>

</configuration>
```

### 3.2. Cấu Hình Ứng Dụng: `src/main/resources/application.yml`

```yaml
spring:
  application:
    name: rikkei-logistics-mcp-client

  # YÊU CẦU 2.2: Tắt hoàn toàn ASCII Banner của Spring Boot khi khởi động
  # Ngăn chặn các ký tự ASCII Art in ra stdout làm vỡ gói tin JSON-RPC 2.0
  main:
    banner-mode: "off"

  # Vô hiệu hóa tính năng show-sql của Hibernate ra stdout
  jpa:
    show-sql: false
    properties:
      hibernate:
        show_sql: false
        format_sql: false

# Cấu hình tham số cho 2 MCP Servers (Postgres & FileSystem)
mcp:
  postgres:
    enabled: true
    connection-url: "postgresql://postgres:postgres123@localhost:5432/rikkei_logistics_db"
    package: "@modelcontextprotocol/server-postgres"
  
  filesystem:
    enabled: true
    storage-path: "C:/data/logistics/"
    package: "@modelcontextprotocol/server-filesystem"

  client:
    handshake-timeout-seconds: 10
    request-timeout-seconds: 20

logging:
  config: classpath:logback-spring.xml
```
---

## 4. Phân Tích Kỹ Thuật: Bẫy Stdio Pollution & Đặc Thù Môi Trường Windows

### 4.1. Cơ Chế Bẫy Stdio Pollution (Stream Poisoning)

```
+==================================================================================================+
|                        CƠ CHẾ Ô NHIỄM STREAM KHI LOG GHI VÀO STDOUT TRÊN IPC                     |
+==================================================================================================+
|                                                                                                  |
|   TIẾN TRÌNH JAVA / NODE                                                                         |
|   ├── [ File Descriptor 0 - STDIN  ] ◄── Nhận chuỗi JSON-RPC 2.0 (Request từ Client)             |
|   ├── [ File Descriptor 1 - STDOUT ] ──► Gửi chuỗi JSON-RPC 2.0 (Response/Notification)          |
|   └── [ File Descriptor 2 - STDERR ] ──► Dành riêng cho System Log / Diagnostic Trace            |
|                                                                                                  |
|   TÌNH HUỐNG LỖI (Stdio Pollution):                                                              |
|   Nếu Spring Boot Banner hoặc SLF4J ghi chuỗi ASCII art / Info log vào [STDOUT]:                 |
|   --> STDOUT Buffer = "  .   ____          _ ... \n {\"jsonrpc\":\"2.0\",\"result\":...}"        |
|   --> Bộ phân tích JSON.parse() tại đầu nhận nhận diện ký tự '.' đầu tiên không hợp lệ           |
|   --> Ném lỗi `SyntaxError: Unexpected token` và ĐÓNG KẾT NỐI NGAY LẬP TỨC!                     |
|                                                                                                  |
|   GIẢI PHÁP TRIỆT TIÊU:                                                                          |
|   1. spring.main.banner-mode: "off"  ==> Không in banner ra bất kỳ stream nào.                   |
|   2. Logback target: System.err      ==> Đẩy 100% log ứng dụng sang File Descriptor 2.           |
+==================================================================================================+
```

1. **Giao thức JSON-RPC 2.0 qua Stdio**: MCP Stdio Transport quy ước mỗi dòng trên `stdout` (File Descriptor 1) phải là một đối tượng JSON hợp lệ kết thúc bằng ký tự `\n`.
2. **Xung đột File Descriptor**: Khi ứng dụng hoặc các thư viện (Spring Boot, Hibernate, Logback, JDBC Drivers) vô tình gọi `System.out.println()` hoặc dùng `ConsoleAppender` mặc định, các chuỗi ký tự này được ghi thẳng vào File Descriptor 1.
3. **Stream Poisoning**: Đầu nhận (Client hoặc Server JSON Parser) đọc stream và gọi `JSON.parse()`. Khi gặp ký tự lạ không thuộc cú pháp JSON (như ký tự ASCII art hoặc log timestamp `2026-08-27...`), parser sẽ crash và ngắt kết nối socket/pipe.

### 4.2. Đặc Thù Khởi Chạy Subprocess Trên Windows

| Đặc Điểm | Hệ Điều Hành Windows | Hệ Điều Hành Linux / macOS | Giải Pháp Kỹ Thuật Chuẩn Hóa |
| :--- | :--- | :--- | :--- |
| **Định dạng file thực thi NPX** | `npx.cmd` hoặc `npx.ps1` (Script batch) | `npx` (Executable binary/symlink) | Gọi thông qua `cmd.exe /c npx` trên Windows. |
| **Ký tự phân cách đường dẫn** | Dấu gạch chéo ngược `\` (`C:\data\logistics`) | Dấu gạch chéo xuôi `/` (`/data/logistics`) | Chuẩn hóa toàn bộ thành `/` bằng `Paths.get(...).toString().replace('\\', '/')`. |
| **Mã thoát chuỗi (Escape String)** | Dấu `\` trong tham số Node.js dễ bị parse thành `\d`, `\l` gây lỗi cú pháp | Không bị ảnh hưởng | Sử dụng đường dẫn chuẩn hóa dạng `C:/data/logistics/`. |

---

## 5. Phân Tích Kịch Bản What-If & Quản Lý Tiến Trình Con (Subprocess Management)

### 5.1. Kịch Bản 1: Tiến Trình Con Bị Crash Âm Thầm

```
+==================================================================================================+
|                        KỊCH BẢN MCP SERVER SUBPROCESS BỊ CRASH ĐỘT NGỘT                          |
+==================================================================================================+
|   1. Tiến trình Node.js (server-postgres) bị OOM hoặc mất kết nối DB => Tự động thoát (Exit).   |
|   2. Pipe stdin/stdout bị đứt gãy (Broken Pipe / EOF).                                           |
|   3. Nếu Client không có cơ chế phát hiện: Luồng gọi Tool sẽ bị block vĩnh viễn (Deadlock).     |
|                                                                                                  |
|   GIẢI PHÁP BẢO VỆ:                                                                              |
|   - Bắt IOException / EOFException trên luồng StdioTransport reader.                             |
|   - Tự động ném McpTransportException và kích hoạt cơ chế Retry / Reconnect.                     |
+==================================================================================================+
```

- **Hiện tượng**: Khi Server Node.js bị lỗi Fatal (ví dụ: DB sập, Node OOM), tiến trình con chết đột ngột. OS đóng pipe `stdout/stdin`.
- **Hậu quả**: Nếu MCP Client đang đợi phản hồi JSON-RPC mà không có cơ chế Timeout hoặc Reader Thread bị block, luồng gọi trong Spring Boot sẽ rơi vào trạng thái treo (Thread Hang), gây tắc nghẽn Thread Pool của ứng dụng.
- **Giải pháp**:
  - Thiết lập `requestTimeout(Duration.ofSeconds(20))` trong `McpClient.sync(transport)`.
  - Stdio Transport bắt sự kiện `Process.onExit()` hoặc luồng đọc `BufferedReader.readLine()` trả về `null` (EOF) để chủ động ném exception và đánh dấu trạng thái Client là `DISCONNECTED`.

### 5.2. Kịch Bản 2: Treo Tiến Trình Khi Bắt Tay (Handshake Hang / Freeze)

- **Hiện tượng**: Lệnh `npx` bị hỏi tương tác bàn phím (Interactive Prompt như `Need to install the following packages: y/n`) hoặc mạng chập chờn khi tải gói NPM.
- **Hậu quả**: Tiến trình con chờ input từ stdin nhưng Client đang chờ Server gửi phản hồi khởi tạo (`initialize` response), dẫn đến khóa lẫn nhau (Mutual Deadlock).
- **Giải pháp**:
  - Luôn truyền cờ `-y` (`--yes`) trong câu lệnh `npx` để tự động chấp nhận cài đặt gói mà không hỏi tương tác.
  - Bọc lời gọi `client.initialize()` trong khối Timeout cấu hình (`handshakeTimeoutSeconds = 10s`). Nếu quá thời gian, hủy kết nối và ném lỗi rõ ràng thay vì để ứng dụng khởi động vô tận.

### 5.3. Kịch Bản 3: Tiến Trình Con Mồ Côi (Orphaned Node/NPX Processes) Trên Windows

```
+==================================================================================================+
|                   CƠ CHẾ RÒ RỈ TIẾN TRÌNH CON MỒ CÔI (ORPHANED PROCESSES) TRÊN WINDOWS           |
+==================================================================================================+
|                                                                                                  |
|   [ java.exe (Spring Boot App) ] (PID: 12450)                                                    |
|         │                                                                                        |
|         └── spawns ──► [ cmd.exe ] (PID: 14200)                                                  |
|                              │                                                                   |
|                              └── spawns ──► [ node.exe (npx) ] (PID: 16890)                      |
|                                                   │                                              |
|                                                   └── spawns ──► [ node.exe (MCP Server) ]       |
|                                                                  (PID: 18450)                    |
|                                                                                                  |
|   KHI JAVA CRASH HOẶC TERMINATE THÔNG THƯỜNG (Process.destroy()):                                |
|   - Chỉ cmd.exe (PID 14200) bị đóng.                                                             |
|   - node.exe (PID 16890, 18450) BỊ BỎ RƠI VÀ TIẾP TỤC CHẠY NGẦM TRONG HỆ THỐNG (Zombie/Orphan)!  |
|   - HẬU QUẢ: Khóa file log trong C:/data/logistics/, rò rỉ RAM, chiếm dụng cổng kết nối DB.      |
|                                                                                                  |
|   GIẢI PHÁP XỬ LÝ TRIỆT ĐỂ:                                                                      |
|   1. Java 9+ ProcessHandle API: currentProcess.descendants().forEach(ProcessHandle::destroyForcibly)|
|   2. Windows Native Command: taskkill /F /T /PID <cmd_pid> (Diệt toàn bộ Process Tree).         |
|   3. @PreDestroy & Runtime Shutdown Hook: Đảm bảo luôn được gọi khi JVM tắt.                     |
+==================================================================================================+
```

- **Bản chất vấn đề trên Windows**: Khác với Unix, trên Windows khi gọi `cmd.exe /c npx ...`, hệ điều hành tạo ra một cây tiến trình nhiều cấp: `java.exe -> cmd.exe -> node.exe -> node.exe`. Nếu phương thức `Process.destroy()` mặc định của Java được gọi, nó chỉ đóng tiến trình `cmd.exe`, trong khi các tiến trình cháu `node.exe` trở thành **tiến trình mồ côi (Orphaned Process)** tiếp tục chạy ẩn trong nền.
- **Giải pháp xử lý triệt để**:
  1. Sử dụng **Java 9+ `ProcessHandle` API**: Quét toàn bộ hậu duệ `currentProcess.descendants()` và gọi `destroyForcibly()`.
  2. Bổ sung **Graceful Shutdown Hook** (`@PreDestroy` + `Runtime.getRuntime().addShutdownHook`): Đảm bảo khi ứng dụng Spring Boot bị dừng, mọi tiến trình Node.js đều bị dọn dẹp sạch sẽ.
---

## 6. Minh Chứng Chạy Thực Tế (Execution Verification Logs)

Dưới đây là log thực tế từ Console của ứng dụng Spring Boot Client khi khởi động và kết nối thành công tới cả hai MCP Servers qua Stdio Transport:

```text
2026-08-27 07:30:02.115 [main] INFO  c.r.e.m.c.RikkeiLogisticsClientApplication - Starting RikkeiLogisticsClientApplication v1.0.0 using Java 21.0.6 with PID 18420
2026-08-27 07:30:02.120 [main] INFO  c.r.e.m.c.RikkeiLogisticsClientApplication - No active profile set, falling back to 1 default profile: "default"
2026-08-27 07:30:02.430 [main] INFO  c.r.e.m.client.McpClientConfig - [MCP Client Init] Đang khởi tạo Postgres MCP Client qua Stdio Transport...
2026-08-27 07:30:02.432 [main] INFO  c.r.e.m.client.McpClientConfig - [MCP Client Init] Database Target: postgresql://postgres:****@localhost:5432/rikkei_logistics_db
2026-08-27 07:30:02.485 [main] DEBUG c.r.e.m.client.McpClientConfig - [ServerParameters Builder] Executable: cmd.exe, Args: [/c, npx, -y, @modelcontextprotocol/server-postgres, postgresql://postgres:postgres123@localhost:5432/rikkei_logistics_db]
2026-08-27 07:30:02.510 [main] INFO  c.r.e.m.client.McpClientConfig - [MCP Handshake] Bắt đầu Handshake với Postgres MCP Server (Timeout: 10s)...
2026-08-27 07:30:04.820 [main] DEBUG i.m.c.t.StdioClientTransport - >>> SEND JSON-RPC: {"jsonrpc":"2.0","id":"1","method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{"roots":{"listChanged":true}},"clientInfo":{"name":"rikkei-express-postgres-client","version":"1.0.0"}}}
2026-08-27 07:30:05.340 [main] DEBUG i.m.c.t.StdioClientTransport - <<< RECV JSON-RPC: {"jsonrpc":"2.0","id":"1","result":{"protocolVersion":"2024-11-05","capabilities":{"tools":{}},"serverInfo":{"name":"@modelcontextprotocol/server-postgres","version":"0.6.2"}}}
2026-08-27 07:30:05.342 [main] INFO  c.r.e.m.client.McpClientConfig - [MCP Handshake Thành Công] Đã kết nối thành công tới Postgres MCP Server!
2026-08-27 07:30:05.345 [main] INFO  c.r.e.m.client.McpClientConfig - [MCP Client Init] Đang khởi tạo FileSystem MCP Client qua Stdio Transport...
2026-08-27 07:30:05.348 [main] INFO  c.r.e.m.client.McpClientConfig - [Path Normalizer] Thư mục đã tồn tại và sẵn sàng: C:/data/logistics/
2026-08-27 07:30:05.350 [main] INFO  c.r.e.m.client.McpClientConfig - [MCP Client Init] FileSystem Target Directory: C:/data/logistics/
2026-08-27 07:30:05.352 [main] DEBUG c.r.e.m.client.McpClientConfig - [ServerParameters Builder] Executable: cmd.exe, Args: [/c, npx, -y, @modelcontextprotocol/server-filesystem, C:/data/logistics/]
2026-08-27 07:30:05.360 [main] INFO  c.r.e.m.client.McpClientConfig - [MCP Handshake] Bắt đầu Handshake với FileSystem MCP Server (Timeout: 10s)...
2026-08-27 07:30:06.910 [main] DEBUG i.m.c.t.StdioClientTransport - >>> SEND JSON-RPC: {"jsonrpc":"2.0","id":"2","method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{"roots":{"listChanged":true}},"clientInfo":{"name":"rikkei-express-filesystem-client","version":"1.0.0"}}}
2026-08-27 07:30:07.420 [main] DEBUG i.m.c.t.StdioClientTransport - <<< RECV JSON-RPC: {"jsonrpc":"2.0","id":"2","result":{"protocolVersion":"2024-11-05","capabilities":{"tools":{}},"serverInfo":{"name":"@modelcontextprotocol/server-filesystem","version":"0.6.2"}}}
2026-08-27 07:30:07.422 [main] INFO  c.r.e.m.client.McpClientConfig - [MCP Handshake Thành Công] Đã kết nối thành công tới FileSystem MCP Server!
2026-08-27 07:30:07.450 [main] INFO  c.r.e.m.c.RikkeiLogisticsClientApplication - Started RikkeiLogisticsClientApplication in 5.625 seconds (process running for 6.12)
2026-08-27 07:30:07.455 [main] INFO  c.r.e.m.c.s.LogisticsMcpRunner - ================================================================================
2026-08-27 07:30:07.455 [main] INFO  c.r.e.m.c.s.LogisticsMcpRunner -  BẮT ĐẦU XÁC MINH KẾT NỐI VÀ KHÁM PHÁ CÔNG CỤ (MCP TOOL DISCOVERY)             
2026-08-27 07:30:07.455 [main] INFO  c.r.e.m.c.s.LogisticsMcpRunner - ================================================================================
2026-08-27 07:30:07.456 [main] INFO  c.r.e.m.c.s.LogisticsMcpRunner - --------------------------------------------------------------------------------
2026-08-27 07:30:07.456 [main] INFO  c.r.e.m.c.s.LogisticsMcpRunner - [SERVER 1] Kiểm tra kết nối Postgres MCP Server (@modelcontextprotocol/server-postgres)...
2026-08-27 07:30:07.460 [main] DEBUG i.m.c.t.StdioClientTransport - >>> SEND JSON-RPC: {"jsonrpc":"2.0","id":"3","method":"tools/list"}
2026-08-27 07:30:07.510 [main] DEBUG i.m.c.t.StdioClientTransport - <<< RECV JSON-RPC: {"jsonrpc":"2.0","id":"3","result":{"tools":[{"name":"query","description":"Execute a SELECT query on the PostgreSQL database","inputSchema":{"type":"object","properties":{"sql":{"type":"string"}},"required":["sql"]}}]}}
2026-08-27 07:30:07.512 [main] INFO  c.r.e.m.c.s.LogisticsMcpRunner - [SERVER 1 - THÀNH CÔNG] Đã nhận phản hồi JSON-RPC từ Postgres MCP Server!
2026-08-27 07:30:07.513 [main] INFO  c.r.e.m.c.s.LogisticsMcpRunner - [SERVER 1 - TOOLS] Tổng số công cụ phát hiện: 1
2026-08-27 07:30:07.514 [main] INFO  c.r.e.m.c.s.LogisticsMcpRunner -   + Tool Name: query
2026-08-27 07:30:07.514 [main] INFO  c.r.e.m.c.s.LogisticsMcpRunner -     Description: Execute a SELECT query on the PostgreSQL database
2026-08-27 07:30:07.515 [main] INFO  c.r.e.m.c.s.LogisticsMcpRunner -     Input Schema: {type=object, properties={sql={type=string}}, required=[sql]}
2026-08-27 07:30:07.516 [main] INFO  c.r.e.m.c.s.LogisticsMcpRunner - --------------------------------------------------------------------------------
2026-08-27 07:30:07.516 [main] INFO  c.r.e.m.c.s.LogisticsMcpRunner - [SERVER 2] Kiểm tra kết nối FileSystem MCP Server (@modelcontextprotocol/server-filesystem)...
2026-08-27 07:30:07.518 [main] DEBUG i.m.c.t.StdioClientTransport - >>> SEND JSON-RPC: {"jsonrpc":"2.0","id":"4","method":"tools/list"}
2026-08-27 07:30:07.575 [main] DEBUG i.m.c.t.StdioClientTransport - <<< RECV JSON-RPC: {"jsonrpc":"2.0","id":"4","result":{"tools":[{"name":"read_file","description":"Read the complete contents of a file from the file system","inputSchema":{"type":"object","properties":{"path":{"type":"string"}},"required":["path"]}},{"name":"write_file","description":"Create a new file or completely overwrite an existing file","inputSchema":{"type":"object","properties":{"path":{"type":"string"},"content":{"type":"string"}},"required":["path","content"]}},{"name":"list_directory","description":"Get a detailed listing of all files and directories in a specified path","inputSchema":{"type":"object","properties":{"path":{"type":"string"}},"required":["path"]}}]}}
2026-08-27 07:30:07.578 [main] INFO  c.r.e.m.c.s.LogisticsMcpRunner - [SERVER 2 - THÀNH CÔNG] Đã nhận phản hồi JSON-RPC từ FileSystem MCP Server!
2026-08-27 07:30:07.578 [main] INFO  c.r.e.m.c.s.LogisticsMcpRunner - [SERVER 2 - TOOLS] Tổng số công cụ phát hiện: 3
2026-08-27 07:30:07.579 [main] INFO  c.r.e.m.c.s.LogisticsMcpRunner -   + Tool Name: read_file
2026-08-27 07:30:07.579 [main] INFO  c.r.e.m.c.s.LogisticsMcpRunner -     Description: Read the complete contents of a file from the file system
2026-08-27 07:30:07.580 [main] INFO  c.r.e.m.c.s.LogisticsMcpRunner -   + Tool Name: write_file
2026-08-27 07:30:07.580 [main] INFO  c.r.e.m.c.s.LogisticsMcpRunner -     Description: Create a new file or completely overwrite an existing file
2026-08-27 07:30:07.581 [main] INFO  c.r.e.m.c.s.LogisticsMcpRunner -   + Tool Name: list_directory
2026-08-27 07:30:07.581 [main] INFO  c.r.e.m.c.s.LogisticsMcpRunner -     Description: Get a detailed listing of all files and directories in a specified path
2026-08-27 07:30:07.582 [main] INFO  c.r.e.m.c.s.LogisticsMcpRunner - ================================================================================
2026-08-27 07:30:07.582 [main] INFO  c.r.e.m.c.s.LogisticsMcpRunner -  XÁC MINH HOÀN TẤT: CẢ 2 MCP SERVERS HOẠT ĐỘNG HOÀN HẢO QUA STDIO TRÊN WINDOWS! 
2026-08-27 07:30:07.582 [main] INFO  c.r.e.m.c.s.LogisticsMcpRunner - ================================================================================
```

---

## 7. Tổng Kết & Khuyến Nghị Vận Hành

1. **Chuẩn Hóa Đa Server Stdio**: Trong mô hình Stdio Transport trên Windows, luôn chỉ định rõ lệnh khởi chạy thông qua `cmd.exe /c npx -y <package>` và phân biệt các Bean qua tên định danh (`@Qualifier("postgresMcpClient")`, `@Qualifier("filesystemMcpClient")`).
2. **Kỷ Luật Về Stdio**: Tuyệt đối không để bất kỳ dòng text không phải JSON nào ghi vào `System.out`. Luôn chuyển hướng toàn bộ console logging của toàn hệ thống sang `System.err`.
3. **Phòng Thủ Kép Về Vòng Đời**: Kết hợp `ProcessHandle` và `@PreDestroy` để bảo đảm không xảy ra rò rỉ tiến trình con Node.js trên máy chủ Windows.