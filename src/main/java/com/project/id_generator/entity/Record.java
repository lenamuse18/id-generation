package com.project.id_generator.entity;

import jakarta.persistence.*;
import jdk.jfr.DataAmount;
import lombok.Data;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Data
@Entity
@Table(name = "records_with_ids")
public class Record {

    @Id
    @Column(name = "generated_id", length = 12)
    private String generatedId;

    @Column(name = "payment_type_id")
    private String paymentTypeId;

    @Column(name = "source_id")
    private String sourceId;

    @Column(name = "thirdparty_id")
    private String thirdpartyId;

    @Column(name = "source_date_created")
    private String sourceDateCreated;

    @Column(name = "source_account_no")
    private String sourceAccountNo;

    @Column(name = "source_trans_id")
    private String sourceTransId;

    @Column(name = "channel_id")
    private String channelId;

    @Column(name = "terminal_id")
    private String terminalId;

    @Column(name = "merchant_id")
    private String merchantId;

    @Column(name = "product_id")
    private String productId;

    @Column(name = "sub_merchant_id")
    private String subMerchantId;

    @Column(name = "accountref")
    private String accountref;

    @Column(name = "accountname")
    private String accountname;

    @Column(name = "paymentmsisdn")
    private String paymentmsisdn;

    @Column(name = "narration", columnDefinition = "TEXT")
    private String narration;

    @Column(name = "currency")
    private String currency;

    @Column(name = "amount", precision = 18, scale = 2)
    private BigDecimal amount;

    @Column(name = "fees", precision = 18, scale = 2)
    private BigDecimal fees;

    @Column(name = "record_year")
    private String year;

    @Column(name = "processor")
    private String processor;

    @Column(name = "country")
    private String country;

    @Column(name = "transtype")
    private String transtype;

    @Column(name = "record_month")
    private String month;

    @Column(name = "created_at")
    private LocalDateTime createdAt;

    @PrePersist
    protected void onCreate() {
        createdAt = LocalDateTime.now();
    }
}