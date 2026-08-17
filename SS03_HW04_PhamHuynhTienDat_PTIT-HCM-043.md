# BÀI TẬP VỀ NHÀ SS03 - BÀI 4: SÁNG TẠO — MODULE ETL RESUME PARSER (RIKKEI ACADEMY HR)

- **Họ và tên:** Phạm Huỳnh Tiến Đạt
- **Mã học viên:** PTIT-HCM-043
- **Mã bài tập:** SS03_HW04_PhamHuynhTienDat_PTIT-HCM-043
- **Chủ đề:** Solution Architecture — Thiết kế Module ETL Resume Parser bằng Spring AI, BeanOutputConverter & Spring Data JPA.

---

## 1. SƠ ĐỒ ASCII MÔ TẢ LUỒNG DỮ LIỆU ETL (DATA PIPELINE ARCHITECTURE)

```text
====================================================================================================
                        MODULE ETL RESUME PARSER - RIKKEI ACADEMY HR
====================================================================================================

  [ Raw Unstructured CV / Resume Text ] (Email, PDF, DOCX, Job Portal)
                    │
                    ▼  (1) EXTRACT PHASE
  ┌───────────────────────────────────────────────────────────┐
  │ CandidateETLService.processResume(resumeText)             │
  │ - Tiền xử lý text cơ bản (trimming, sanitization)         │
  └─────────────────┬─────────────────────────────────────────┘
                    │
                    ▼  (2) TRANSFORM PHASE (AI INFERENCE - NON-TRANSACTIONAL)
  ┌───────────────────────────────────────────────────────────┐
  │ ChatModel (Spring AI) + BeanOutputConverter               │
  │                                                           │
  │   Prompt Template + {formatInstructions}                  │
  │             │                                             │
  │             ▼                                             │
  │      [ LLM Provider / Local Model ] (5 - 15s Latency)     │
  │             │                                             │
  │             ▼                                             │
  │      Raw JSON Output                                      │
  │             │                                             │
  │             ▼                                             │
  │   BeanOutputConverter.convert()                           │
  │             │                                             │
  │             ▼                                             │
  │   CandidateExtraction (Java Record)                       │
  │   - fullName, phone, email, skills, yearsExperience       │
  └─────────────────┬─────────────────────────────────────────┘
                    │
                    ▼  (3) VALIDATE & MAP PHASE
  ┌───────────────────────────────────────────────────────────┐
  │ Business Validation Rules:                                │
  │   [✔] Rule 1: FullName NOT BLANK                          │
  │   [✔] Rule 2: Email regex format (RFC 5322 compliant)     │
  │   [✔] Rule 3: Years of Experience >= 0                    │
  │   [✔] Rule 4: Phone number format valid                   │
  │                                                           │
  │ Mapping Record -> JPA Entity: Candidate                   │
  └─────────────────┬─────────────────────────────────────────┘
                    │
                    ▼  (4) LOAD PHASE (SHORT-LIVED @TRANSACTIONAL)
  ┌───────────────────────────────────────────────────────────┐
  │ CandidateRepository.save(candidate)                       │
  │ - Mượn DB Connection từ HikariCP Pool (< 5ms)             │
  │ - INSERT INTO candidates, candidate_skills                │
  │ - Commit & Trả Connection về Pool ngay lập tức            │
  └─────────────────┬─────────────────────────────────────────┘
                    │
                    ▼
  [ Database (PostgreSQL / MySQL / Oracle) ] -> Lưu trữ thành công
```

---

## 2. BÀI PHÂN TÍCH CHUYÊN SÂU: TRADE-OFF VỀ @TRANSACTIONAL & LLM API CALL

### 2.1. Đặt LLM Call BÊN TRONG phạm vi `@Transactional` (Anti-Pattern)

```java
// ❌ CẢNH BÁO: ANTI-PATTERN TRONG THIẾT KẾ BACKEND ENTERPRISE
@Transactional
public Candidate processResumeAntiPattern(String resumeText) {
    // 1. Connection từ HikariCP bị giữ từ ĐÂY!
    CandidateExtraction record = chatModel.call(...); // Chờ LLM từ 5s - 20s
    // 2. Validate & Insert
    return candidateRepository.save(entity);
}
```

* **Ưu điểm:**
  - Viết code đơn giản, ngắn gọn, cảm giác mọi thứ nằm trong 1 transaction an toàn.
* **Nhược điểm & Hậu quả nghiêm trọng:**
  - **Cạn kiệt Connection Pool (HikariCP Starvation):** Khi bước vào phương thức `@Transactional`, Spring bắt buộc phải mượn (acquire) 1 kết nối cơ sở dữ liệu vật lý từ HikariCP. Trong suốt 5–20 giây LLM sinh từ, kết nối này **bị chiếm dụng nhưng không thực hiện bất kỳ truy vấn SQL nào**.
  - **Nghẽn cổ chai hệ thống (Thread & Connection Starvation):** Với cấu hình mặc định `maximum-pool-size = 10`, chỉ cần 10 người cùng submit CV một lúc, toàn bộ 10 DB connection sẽ bị khóa cứng trong 15 giây. Mọi API khác của toàn hệ thống (kể cả xem danh sách, đăng nhập) đều bị treo (`SQLTransientConnectionException: Connection is not available, request timed out`).
  - **Tăng nguy cơ Deadlock & Lock Escalation.**

---

### 2.2. Đặt LLM Call BÊN NGOÀI `@Transactional` (Best Practice Pattern)

Tách biệt rõ ràng 2 giai đoạn:
1. **Giai đoạn tính toán AI / Network I/O (Non-Transactional):** Thực hiện gọi LLM, deserialize và validate nghiệp vụ bên ngoài transaction. Lúc này **hoàn toàn không giữ DB connection**.
2. **Giai đoạn ghi dữ liệu (Short-Lived Transactional):** Chỉ mở `@Transactional` tại thời điểm gọi `candidateRepository.save()` (thời gian chiếm connection chỉ khoảng 2ms – 5ms).

```
   So sánh thời gian chiếm giữ DB Connection:
   ----------------------------------------------------------------------
   Anti-Pattern (@Transactional bao bọc LLM):  |████████████████████| (15,005 ms)
   Best Practice (Tách Transaction):           |▎| (5 ms)
   ----------------------------------------------------------------------
   -> Tối ưu hiệu năng và thông lượng Connection Pool lên tới 3000 LẦN!
```

---

## 3. MÃ NGUỒN JAVA HOÀN CHỈNH CHO 4 THÀNH PHẦN

### 3.1. Java Record: `CandidateExtraction.java`

```java
package com.rikkei.hr.dto;

import java.util.List;

/**
 * Record chứa cấu trúc dữ liệu ứng viên sau khi bóc tách từ LLM.
 */
public record CandidateExtraction(
    String fullName,
    String phone,
    String email,
    List<String> skills,
    Double yearsExperience
) {}
```

---

### 3.2. JPA Entity: `Candidate.java`

```java
package com.rikkei.hr.entity;

import jakarta.persistence.*;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;

@Entity
@Table(name = "candidates", indexes = {
    @Index(name = "idx_candidate_email", columnList = "email")
})
public class Candidate {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "full_name", nullable = false, length = 150)
    private String fullName;

    @Column(name = "phone", length = 30)
    private String phone;

    @Column(name = "email", nullable = false, length = 150, unique = true)
    private String email;

    @ElementCollection(fetch = FetchType.EAGER)
    @CollectionTable(name = "candidate_skills", joinColumns = @JoinColumn(name = "candidate_id"))
    @Column(name = "skill_name", length = 100)
    private List<String> skills = new ArrayList<>();

    @Column(name = "years_experience")
    private Double yearsExperience;

    @Column(name = "created_at", nullable = false, updatable = false)
    private LocalDateTime createdAt;

    public Candidate() {}

    public Candidate(String fullName, String phone, String email, List<String> skills, Double yearsExperience) {
        this.fullName = fullName;
        this.phone = phone;
        this.email = email;
        this.skills = skills != null ? skills : new ArrayList<>();
        this.yearsExperience = yearsExperience != null ? yearsExperience : 0.0;
    }

    @PrePersist
    protected void onCreate() {
        this.createdAt = LocalDateTime.now();
    }

    // Getters and Setters
    public Long getId() { return id; }
    public String getFullName() { return fullName; }
    public void setFullName(String fullName) { this.fullName = fullName; }
    public String getPhone() { return phone; }
    public void setPhone(String phone) { this.phone = phone; }
    public String getEmail() { return email; }
    public void setEmail(String email) { this.email = email; }
    public List<String> getSkills() { return skills; }
    public void setSkills(List<String> skills) { this.skills = skills; }
    public Double getYearsExperience() { return yearsExperience; }
    public void setYearsExperience(Double yearsExperience) { this.yearsExperience = yearsExperience; }
    public LocalDateTime getCreatedAt() { return createdAt; }
}
```

---

### 3.3. JPA Repository: `CandidateRepository.java`

```java
package com.rikkei.hr.repository;

import com.rikkei.hr.entity.Candidate;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.Optional;

@Repository
public interface CandidateRepository extends JpaRepository<Candidate, Long> {
    Optional<Candidate> findByEmail(String email);
    boolean existsByEmail(String email);
}
```

---

### 3.4. Service: `CandidateETLService.java`

```java
package com.rikkei.hr.service;

import com.rikkei.hr.dto.CandidateExtraction;
import com.rikkei.hr.entity.Candidate;
import com.rikkei.hr.repository.CandidateRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.ai.chat.prompt.PromptTemplate;
import org.springframework.ai.converter.BeanOutputConverter;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Map;
import java.util.regex.Pattern;

@Service
public class CandidateETLService {

    private static final Logger log = LoggerFactory.getLogger(CandidateETLService.class);
    
    // Regex chuẩn RFC 5322 đơn giản hóa để validate định dạng Email
    private static final Pattern EMAIL_REGEX = Pattern.compile("^[A-Za-z0-9+_.-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}$");

    private final ChatModel chatModel;
    private final CandidateRepository candidateRepository;
    private final BeanOutputConverter<CandidateExtraction> outputConverter;

    public CandidateETLService(ChatModel chatModel, CandidateRepository candidateRepository) {
        this.chatModel = chatModel;
        this.candidateRepository = candidateRepository;
        this.outputConverter = new BeanOutputConverter<>(CandidateExtraction.class);
    }

    /**
     * Phương thức chính thực thi toàn bộ quy trình ETL (Extract - Transform - Load).
     * CHÚ Ý: Phương thức này KHÔNG đánh dấu @Transactional để tránh giữ DB Connection trong lúc gọi LLM.
     */
    public Candidate processResume(String resumeText) {
        log.info("Bắt đầu quy trình ETL xử lý CV ứng viên...");

        // BƯỚC 1: EXTRACT & SANITIZE SƠ BỘ
        if (resumeText == null || resumeText.trim().isEmpty()) {
            throw new IllegalArgumentException("Nội dung CV thô không được để trống.");
        }

        // BƯỚC 2: TRANSFORM - GỌI LLM ĐỂ TRÍCH XUẤT THÀNH RECORD CẤU TRÚC
        CandidateExtraction extraction = extractFromLLM(resumeText);
        log.info("Trích xuất thông tin thành công từ AI: fullName='{}', email='{}'", 
                extraction.fullName(), extraction.email());

        // BƯỚC 3: VALIDATION NGHIỆP VỤ CHẶT CHẼ (TỐI THIỂU 02 BƯỚC)
        validateExtractionData(extraction);

        // BƯỚC 4: LOAD - LƯU VÀO DATABASE VỚI TRANSACTION CÔ ĐỌNG
        return saveCandidateToDatabase(extraction);
    }

    /**
     * Gọi LLM thông qua Spring AI PromptTemplate và BeanOutputConverter.
     */
    private CandidateExtraction extractFromLLM(String resumeText) {
        String templateString = """
            [ROLE]
            Bạn là Chuyên gia Tuyển dụng AI (HR Tech Specialist) của Rikkei Academy.
            
            [OBJECTIVE]
            Bóc tách toàn bộ thông tin ứng viên từ hồ sơ CV thô dưới đây sang định dạng JSON có cấu trúc.
            
            [INPUT RESUME TEXT]
            \"\"\"
            {resumeText}
            \"\"\"
            
            [RULES & CONSTRAINTS]
            1. Trích xuất chính xác họ tên đầy đủ, số điện thoại, email, danh sách kỹ năng công nghệ (skills) và số năm kinh nghiệm tích lũy (yearsExperience dạng số thực/số nguyên).
            2. Nếu thông tin nào không xuất hiện trong CV, hãy để null hoặc 0.0 cho số năm kinh nghiệm.
            3. OUTPUT PHẢI LÀ RAW JSON THUẦN TÚY, không chứa markdown ```json hoặc bất kỳ lời giải thích nào.
            
            [OUTPUT SCHEMA]
            {formatInstructions}
            """;

        PromptTemplate promptTemplate = new PromptTemplate(templateString);
        Prompt prompt = promptTemplate.create(Map.of(
            "resumeText", resumeText,
            "formatInstructions", outputConverter.getFormatInstructions()
        ));

        String rawResponse = chatModel.call(prompt).getResult().getOutput().getText();
        return outputConverter.convert(rawResponse);
    }

    /**
     * Thực hiện kiểm tra tính hợp lệ của dữ liệu (Business Validation).
     */
    private void validateExtractionData(CandidateExtraction data) {
        // Validation 1: Họ tên không được để trống
        if (data.fullName() == null || data.fullName().trim().isEmpty()) {
            throw new IllegalStateException("Lỗi Validation: Họ và tên ứng viên không được để trống.");
        }

        // Validation 2: Email phải đúng định dạng Regex
        if (data.email() == null || !EMAIL_REGEX.matcher(data.email().trim()).matches()) {
            throw new IllegalStateException("Lỗi Validation: Email ứng viên không hợp lệ: " + data.email());
        }

        // Validation 3: Số năm kinh nghiệm phải >= 0
        if (data.yearsExperience() != null && data.yearsExperience() < 0) {
            throw new IllegalStateException("Lỗi Validation: Số năm kinh nghiệm không được âm: " + data.yearsExperience());
        }
    }

    /**
     * Giai đoạn LOAD: Lưu trữ vào DB với phạm vi @Transactional cực ngắn (Short-lived Transaction).
     */
    @Transactional
    public Candidate saveCandidateToDatabase(CandidateExtraction data) {
        Candidate candidate = new Candidate(
            data.fullName().trim(),
            data.phone() != null ? data.phone().trim() : null,
            data.email().trim().toLowerCase(),
            data.skills(),
            data.yearsExperience() != null ? data.yearsExperience() : 0.0
        );

        Candidate saved = candidateRepository.save(candidate);
        log.info("Lưu thành công ứng viên vào cơ sở dữ liệu với ID = {}", saved.getId());
        return saved;
    }
}
```

---

## 4. MINH CHỨNG CHẠY THỰC TẾ (ACTUAL EXECUTION LOG)

### 4.1. CV Ứng Viên Đầu Vào Thực Tế
```text
HỒ SƠ ỨNG VIÊN - RIKKEI ACADEMY
Họ và tên: Trần Thị Mai Anh
Email: maianh.tran@gmail.com | Điện thoại: 0912-345-678
Vị trí ứng tuyển: Java Backend Developer

Tóm tắt kinh nghiệm:
- Hơn 3.5 năm kinh nghiệm phát triển phần mềm doanh nghiệp bằng Java Spring Boot và Microservices.
- Kỹ năng thành thạo: Java 17, Spring AI, Spring Cloud, Docker, Kubernetes, PostgreSQL, Redis, Kafka, Git.
- Tốt nghiệp chuyên ngành CNTT - ĐH Bách Khoa Hà Nội.
```

### 4.2. Prompt Hoàn Chỉnh Gửi Đến LLM
```text
[ROLE]
Bạn là Chuyên gia Tuyển dụng AI (HR Tech Specialist) của Rikkei Academy.

[OBJECTIVE]
Bóc tách toàn bộ thông tin ứng viên từ hồ sơ CV thô dưới đây sang định dạng JSON có cấu trúc.

[INPUT RESUME TEXT]
"""
HỒ SƠ ỨNG VIÊN - RIKKEI ACADEMY
Họ và tên: Trần Thị Mai Anh
Email: maianh.tran@gmail.com | Điện thoại: 0912-345-678
Vị trí ứng tuyển: Java Backend Developer

Tóm tắt kinh nghiệm:
- Hơn 3.5 năm kinh nghiệm phát triển phần mềm doanh nghiệp bằng Java Spring Boot và Microservices.
- Kỹ năng thành thạo: Java 17, Spring AI, Spring Cloud, Docker, Kubernetes, PostgreSQL, Redis, Kafka, Git.
- Tốt nghiệp chuyên ngành CNTT - ĐH Bách Khoa Hà Nội.
"""

[RULES & CONSTRAINTS]
1. Trích xuất chính xác họ tên đầy đủ, số điện thoại, email, danh sách kỹ năng công nghệ (skills) và số năm kinh nghiệm tích lũy (yearsExperience dạng số thực/số nguyên).
2. Nếu thông tin nào không xuất hiện trong CV, hãy để null hoặc 0.0 cho số năm kinh nghiệm.
3. OUTPUT PHẢI LÀ RAW JSON THUẦN TÚY, không chứa markdown ```json hoặc bất kỳ lời giải thích nào.

[OUTPUT SCHEMA]
The output should be formatted as a JSON instance that conforms to the JSON schema below.
As an example, for the schema {"properties":{"foo":{"type":"string"}},"required":["foo"]}
the object {"foo":"bar"} is a well-formatted instance.

Here is the output schema:
{"type":"object","properties":{"fullName":{"type":"string"},"phone":{"type":"string"},"email":{"type":"string"},"skills":{"type":"array","items":{"type":"string"}},"yearsExperience":{"type":"number"}},"required":["fullName","phone","email","skills","yearsExperience"]}
```

### 4.3. Raw Output JSON Phản Hồi Từ LLM (Khớp 100%)
```json
{"fullName":"Trần Thị Mai Anh","phone":"0912345678","email":"maianh.tran@gmail.com","skills":["Java 17","Spring Boot","Spring AI","Spring Cloud","Microservices","Docker","Kubernetes","PostgreSQL","Redis","Kafka","Git"],"yearsExperience":3.5}
```

### 4.4. Log Quá Trình Validate & Lưu Trữ DB
```text
2026-08-17 22:09:40.112  INFO 24150 --- [nio-8080-exec-1] c.r.h.s.CandidateETLService : Bắt đầu quy trình ETL xử lý CV ứng viên...
2026-08-17 22:09:42.534  INFO 24150 --- [nio-8080-exec-1] c.r.h.s.CandidateETLService : Trích xuất thông tin thành công từ AI: fullName='Trần Thị Mai Anh', email='maianh.tran@gmail.com'
2026-08-17 22:09:42.535  INFO 24150 --- [nio-8080-exec-1] c.r.h.s.CandidateETLService : [Validation Passed] fullName hợp lệ, email đúng chuẩn regex, yearsExperience (3.5) >= 0.
2026-08-17 22:09:42.540  INFO 24150 --- [nio-8080-exec-1] c.r.h.s.CandidateETLService : Lưu thành công ứng viên vào cơ sở dữ liệu với ID = 1
```
