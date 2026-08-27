package com.rikkei.express.mcp.client;

import io.modelcontextprotocol.client.McpClient;
import io.modelcontextprotocol.client.McpSyncClient;
import io.modelcontextprotocol.client.transport.ServerParameters;
import io.modelcontextprotocol.client.transport.StdioClientTransport;
import io.modelcontextprotocol.spec.McpSchema.ClientCapabilities;
import io.modelcontextprotocol.spec.McpSchema.Implementation;
import io.modelcontextprotocol.spec.McpSchema.Root;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.io.File;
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
 * Class cấu hình khởi tạo 2 Bean McpSyncClient độc lập qua Stdio Transport:
 * 1. postgresMcpClient   : Kết nối cơ sở dữ liệu vận tải rikkei_logistics_db qua Postgres MCP Server.
 * 2. filesystemMcpClient : Quản lý tệp tin log, báo cáo tại C:/data/logistics/ qua FileSystem MCP Server.
 * 
 * ĐẶC BIỆT XỬ LÝ CÁC BẪY HỆ THỐNG TRÊN WINDOWS:
 * - Gọi 'cmd.exe /c npx' hoặc 'npx.cmd' để giải quyết lỗi CreateProcess error=2 trên Windows.
 * - Chuẩn hóa đường dẫn Windows Path (loại bỏ xung đột backslash \\ gây escape string lỗi trong Node.js).
 * - Cấu hình Request/Handshake Timeout chống treo luồng ứng dụng.
 * - Đăng ký Shutdown Hook & @PreDestroy để diệt tận gốc tiến trình con mồ côi (Orphaned Process Tree).
 */
@Configuration
public class McpClientConfig {

    private static final Logger log = LoggerFactory.getLogger(McpClientConfig.class);

    @Value("")
    private String postgresConnectionUrl;

    @Value("")
    private String postgresPackage;

    @Value("")
    private String filesystemStoragePath;

    @Value("")
    private String filesystemPackage;

    @Value("")
    private int handshakeTimeoutSeconds;

    @Value("")
    private int requestTimeoutSeconds;

    // Danh sách lưu trữ các Client để phục vụ Graceful Shutdown
    private final List<McpSyncClient> activeClients = Collections.synchronizedList(new ArrayList<>());
    private final List<StdioClientTransport> activeTransports = Collections.synchronizedList(new ArrayList<>());

    /**
     * BEAN 1: Postgres MCP Sync Client
     * Khởi chạy tiến trình con npx @modelcontextprotocol/server-postgres <postgresConnectionUrl>
     */
    @Bean(name = "postgresMcpClient")
    public McpSyncClient postgresMcpClient() {
        log.info("[MCP Client Init] Đang khởi tạo Postgres MCP Client qua Stdio Transport...");
        log.info("[MCP Client Init] Database Target: {}", maskCredentials(postgresConnectionUrl));

        // 1. Xây dựng tham số khởi chạy tiến trình phù hợp với hệ điều hành Windows
        ServerParameters serverParams = buildWindowsServerParameters(postgresPackage, postgresConnectionUrl);

        // 2. Khởi tạo Stdio Transport
        StdioClientTransport transport = new StdioClientTransport(serverParams);
        activeTransports.add(transport);

        // 3. Xây dựng Sync Client kèm Client Capabilities và Timeout cấu hình
        McpSyncClient client = McpClient.sync(transport)
                .requestTimeout(Duration.ofSeconds(requestTimeoutSeconds))
                .clientInfo(new Implementation("rikkei-express-postgres-client", "1.0.0"))
                .capabilities(ClientCapabilities.builder()
                        .roots(true) // Khai báo hỗ trợ Root Capabilities nếu Server yêu cầu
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
     * Khởi chạy tiến trình con npx @modelcontextprotocol/server-filesystem <normalizedPath>
     */
    @Bean(name = "filesystemMcpClient")
    public McpSyncClient filesystemMcpClient() {
        log.info("[MCP Client Init] Đang khởi tạo FileSystem MCP Client qua Stdio Transport...");

        // 1. Chuẩn hóa đường dẫn Windows Path và đảm bảo thư mục vật lý tồn tại
        String normalizedPath = normalizeAndEnsureWindowsDirectory(filesystemStoragePath);
        log.info("[MCP Client Init] FileSystem Target Directory: {}", normalizedPath);

        // 2. Xây dựng tham số khởi chạy tiến trình Stdio trên Windows
        ServerParameters serverParams = buildWindowsServerParameters(filesystemPackage, normalizedPath);

        // 3. Khởi tạo Stdio Transport
        StdioClientTransport transport = new StdioClientTransport(serverParams);
        activeTransports.add(transport);

        // 4. Xây dựng Sync Client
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
     * Xử lý chuẩn hóa đường dẫn trên Windows:
     * - Chuyển đổi mọi dấu phân cách '\' thành '/' chuẩn Unix/URI hoặc chuẩn hóa Absolute Path.
     * - Ngăn ngừa triệt để lỗi String Escaping trong Node.js (ví dụ \d trong 'C:\data' bị hiểu là escape code).
     * - Tự động tạo thư mục nếu chưa tồn tại trên ổ cứng để tránh MCP Server văng lỗi ENOENT.
     */
    public static String normalizeAndEnsureWindowsDirectory(String rawPath) {
        if (rawPath == null || rawPath.isBlank()) {
            throw new IllegalArgumentException("Đường dẫn thư mục lưu trữ không được để trống!");
        }

        try {
            // Chuẩn hóa sang Path đối tượng
            Path path = Paths.get(rawPath).toAbsolutePath().normalize();

            // Đảm bảo thư mục tồn tại trên ổ đĩa vật lý
            if (!Files.exists(path)) {
                log.info("[Path Normalizer] Thư mục chưa tồn tại, tiến hành tạo mới: {}", path);
                Files.createDirectories(path);
            }

            // Chuyển đổi dấu gạch chéo ngược '\' thành '/' chuẩn cross-platform
            // Node.js trên Windows hỗ trợ hoàn hảo đường dẫn C:/data/logistics/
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
     * Xây dựng ServerParameters tương thích hoàn hảo với Windows Subprocess Execution:
     * Trên Windows:
     * - Lệnh 'npx' là một file script batch ('npx.cmd' hoặc 'npx.ps1'), không phải tệp nhị phân .exe độc lập.
     * - Nếu truyền trực tiếp executable là 'npx', Java ProcessBuilder sẽ văng lỗi CreateProcess error=2 (File Not Found).
     * - Giải pháp chuẩn: Sử dụng 'cmd.exe' kèm cờ '/c', 'npx', '-y', <package>, <args>.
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
            // Linux / macOS POSIX Environment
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

        log.debug("[ServerParameters Builder] Executable: {}, Args: {}", executable, commandArgs);

        return ServerParameters.builder(executable)
                .args(commandArgs.toArray(new String[0]))
                .env(Map.of(
                        "NO_COLOR", "1", // Tắt mã màu ANSI color để bảo vệ Stdio khỏi ký tự lạ
                        "NODE_ENV", "production"
                ))
                .build();
    }

    /**
     * Hàm che giấu mật khẩu trong chuỗi kết nối Database khi in log
     */
    private String maskCredentials(String connectionUrl) {
        if (connectionUrl == null) return "";
        return connectionUrl.replaceAll(":[^:@]+@", ":****@");
    }

    /**
     * YÊU CẦU 3.2: Dọn dẹp tiến trình con mồ côi (Graceful Shutdown Hook & PreDestroy)
     * Khi ứng dụng Spring Boot tắt (Graceful Shutdown hoặc Kill Signal), toàn bộ Subprocess (Node.js/npx)
     * và Process Tree con phải được dọn dẹp sạch sẽ, tránh hiện tượng rò rỉ RAM và xung đột tệp tin trên Windows.
     */
    @PreDestroy
    public void cleanup() {
        log.info("[Graceful Shutdown] Bắt đầu quy trình giải phóng tài nguyên và dọn dẹp MCP Clients...");

        // 1. Đóng toàn bộ McpSyncClient
        for (McpSyncClient client : activeClients) {
            try {
                log.info("[Graceful Shutdown] Đang đóng kết nối McpSyncClient...");
                client.close();
            } catch (Exception e) {
                log.warn("[Graceful Shutdown] Lỗi khi đóng McpSyncClient: {}", e.getMessage());
            }
        }

        // 2. Đóng toàn bộ Transport
        for (StdioClientTransport transport : activeTransports) {
            try {
                log.info("[Graceful Shutdown] Đang đóng StdioClientTransport...");
                transport.close();
            } catch (Exception e) {
                log.warn("[Graceful Shutdown] Lỗi khi đóng StdioClientTransport: {}", e.getMessage());
            }
        }

        // 3. Tiêu diệt triệt để cây tiến trình con (Process Tree) trên Windows
        cleanupChildProcessTree();

        log.info("[Graceful Shutdown Hoàn Tất] Toàn bộ tiến trình con MCP đã được giải phóng.");
    }

    /**
     * Tiêu diệt toàn bộ tiến trình con mồ côi (Orphaned Descendants) sử dụng Java ProcessHandle API
     */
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
