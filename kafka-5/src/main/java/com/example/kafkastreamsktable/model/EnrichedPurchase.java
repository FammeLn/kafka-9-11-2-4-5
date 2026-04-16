package com.example.kafkastreamsktable.model;

/**
 * RU: Результат join покупки с метаданными департамента.
 * EN: Result of joining purchase with department metadata.
 */
public class EnrichedPurchase {
    private Purchase purchase;
    private DepartmentInfo departmentInfo;
    private String joinSource;

    public EnrichedPurchase() {
    }

    public EnrichedPurchase(Purchase purchase, DepartmentInfo departmentInfo, String joinSource) {
        this.purchase = purchase;
        this.departmentInfo = departmentInfo;
        this.joinSource = joinSource;
    }

    public Purchase getPurchase() {
        return purchase;
    }

    public void setPurchase(Purchase purchase) {
        this.purchase = purchase;
    }

    public DepartmentInfo getDepartmentInfo() {
        return departmentInfo;
    }

    public void setDepartmentInfo(DepartmentInfo departmentInfo) {
        this.departmentInfo = departmentInfo;
    }

    public String getJoinSource() {
        return joinSource;
    }

    public void setJoinSource(String joinSource) {
        this.joinSource = joinSource;
    }

    @Override
    public String toString() {
        return "EnrichedPurchase{" +
                "purchase=" + purchase +
                ", departmentInfo=" + departmentInfo +
                ", joinSource='" + joinSource + '\'' +
                '}';
    }
}
