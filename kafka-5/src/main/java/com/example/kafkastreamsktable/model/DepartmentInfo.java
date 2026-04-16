package com.example.kafkastreamsktable.model;

/**
 * RU: Справочник департаментов (для KTable/GlobalKTable lookup).
 * EN: Department reference data (for KTable/GlobalKTable lookup).
 */
public class DepartmentInfo {
    private String department;
    private String manager;
    private String region;
    private double riskFactor;

    public DepartmentInfo() {
    }

    public DepartmentInfo(String department, String manager, String region, double riskFactor) {
        this.department = department;
        this.manager = manager;
        this.region = region;
        this.riskFactor = riskFactor;
    }

    public String getDepartment() {
        return department;
    }

    public void setDepartment(String department) {
        this.department = department;
    }

    public String getManager() {
        return manager;
    }

    public void setManager(String manager) {
        this.manager = manager;
    }

    public String getRegion() {
        return region;
    }

    public void setRegion(String region) {
        this.region = region;
    }

    public double getRiskFactor() {
        return riskFactor;
    }

    public void setRiskFactor(double riskFactor) {
        this.riskFactor = riskFactor;
    }

    @Override
    public String toString() {
        return "DepartmentInfo{" +
                "department='" + department + '\'' +
                ", manager='" + manager + '\'' +
                ", region='" + region + '\'' +
                ", riskFactor=" + riskFactor +
                '}';
    }
}
