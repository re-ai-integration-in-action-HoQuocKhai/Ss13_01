package com.rikkei.express.mcp.client;

import org.springframework.boot.Banner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Lớp khởi chạy ứng dụng RikkeiExpress Multi-Server MCP Client.
 * 
 * PHÒNG THỦ CHỐNG STDIO POLLUTION ĐA TẦNG:
 * 1. Tầng cấu hình YAML: spring.main.banner-mode: "off"
 * 2. Tầng mã nguồn Java: app.setBannerMode(Banner.Mode.OFF) (Defense-in-depth)
 * 3. Tầng logging: logback-spring.xml chuyển hướng toàn bộ console sang System.err
 */
@SpringBootApplication
public class RikkeiLogisticsClientApplication {

    public static void main(String[] args) {
        SpringApplication app = new SpringApplication(RikkeiLogisticsClientApplication.class);

        // Vô hiệu hóa triệt để ASCII Banner ở cấp độ Application khởi chạy
        app.setBannerMode(Banner.Mode.OFF);

        app.run(args);
    }
}
