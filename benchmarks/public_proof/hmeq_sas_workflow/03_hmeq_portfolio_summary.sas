/* ============================================================================
 * Wave 3: Executive Portfolio Default & Exposure Summary by Job x LTV Band
 * Exercises: PROC SQL grouped aggregations, default rate calculation,
 *            deterministic sorting for Gold-layer Databricks Delta mart.
 * ============================================================================ */

libname silver '/data/silver';
libname gold '/data/gold';

proc sql;
    create table gold.hmeq_portfolio_summary as
    select
        job_category,
        ltv_band,
        count(*) as loan_count,
        sum(BAD) as default_count,
        round(sum(BAD) / count(*), 4) as default_rate,
        round(sum(loan), 2) as total_loan_volume,
        round(avg(loan), 2) as avg_loan_amount,
        sum(severe_credit_event) as severe_event_loans,
        sum(debtinc_missing_flag) as missing_dti_loans
    from silver.hmeq_features
    group by job_category, ltv_band
    order by job_category, ltv_band;
quit;
