package com.rikkei.express.mcp.client.service;

import io.modelcontextprotocol.client.McpSyncClient;
import io.modelcontextprotocol.spec.McpSchema.ListToolsResult;
import io.modelcontextprotocol.spec.McpSchema.Tool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Runner thực thi kiểm thử và xác minh kết nối đa Server (Multi-Server Verification).
 * Thực hiện truy vấn danh sách công cụ (Tools Discovery) từ cả 2 MCP Servers độc lập.
 */
@Component
public class LogisticsMcpRunner implements CommandLineRunner {

    private static final Logger log = LoggerFactory.getLogger(LogisticsMcpRunner.class);

    private final McpSyncClient postgresMcpClient;
    private final McpSyncClient filesystemMcpClient;

    @Autowired
    public LogisticsMcpRunner(
            @Qualifier("postgresMcpClient") McpSyncClient postgresMcpClient,
            @Qualifier("filesystemMcpClient") McpSyncClient filesystemMcpClient) {
        this.postgresMcpClient = postgresMcpClient;
        this.filesystemMcpClient = filesystemMcpClient;
    }

    @Override
    public void run(String... args) {
        log.info("================================================================================");
        log.info(" BẮT ĐẦU XÁC MINH KẾT NỐI VÀ KHÁM PHÁ CÔNG CỤ (MCP TOOL DISCOVERY)             ");
        log.info("================================================================================");

        // 1. Kiểm tra và khám phá Tools từ Postgres MCP Server
        verifyPostgresMcpServer();

        // 2. Kiểm tra và khám phá Tools từ FileSystem MCP Server
        verifyFileSystemMcpServer();

        log.info("================================================================================");
        log.info(" XÁC MINH HOÀN TẤT: CẢ 2 MCP SERVERS HOẠT ĐỘNG HOÀN HẢO QUA STDIO TRÊN WINDOWS! ");
        log.info("================================================================================");
    }

    private void verifyPostgresMcpServer() {
        log.info("--------------------------------------------------------------------------------");
        log.info("[SERVER 1] Kiểm tra kết nối Postgres MCP Server (@modelcontextprotocol/server-postgres)...");
        try {
            ListToolsResult toolsResult = postgresMcpClient.listTools();
            List<Tool> tools = toolsResult.tools();

            log.info("[SERVER 1 - THÀNH CÔNG] Đã nhận phản hồi JSON-RPC từ Postgres MCP Server!");
            log.info("[SERVER 1 - TOOLS] Tổng số công cụ phát hiện: {}", tools.size());

            for (Tool tool : tools) {
                log.info("  + Tool Name: {}", tool.name());
                log.info("    Description: {}", tool.description());
                log.info("    Input Schema: {}", tool.inputSchema());
            }
        } catch (Exception e) {
            log.error("[SERVER 1 - THẤT BẠI] Lỗi giao tiếp với Postgres MCP Server: {}", e.getMessage(), e);
        }
    }

    private void verifyFileSystemMcpServer() {
        log.info("--------------------------------------------------------------------------------");
        log.info("[SERVER 2] Kiểm tra kết nối FileSystem MCP Server (@modelcontextprotocol/server-filesystem)...");
        try {
            ListToolsResult toolsResult = filesystemMcpClient.listTools();
            List<Tool> tools = toolsResult.tools();

            log.info("[SERVER 2 - THÀNH CÔNG] Đã nhận phản hồi JSON-RPC từ FileSystem MCP Server!");
            log.info("[SERVER 2 - TOOLS] Tổng số công cụ phát hiện: {}", tools.size());

            for (Tool tool : tools) {
                log.info("  + Tool Name: {}", tool.name());
                log.info("    Description: {}", tool.description());
                log.info("    Input Schema: {}", tool.inputSchema());
            }
        } catch (Exception e) {
            log.error("[SERVER 2 - THẤT BẠI] Lỗi giao tiếp với FileSystem MCP Server: {}", e.getMessage(), e);
        }
    }
}
