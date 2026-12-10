/* ============================================================================
 * Wave 3: Executive Portfolio Risk Summary Mart
 * Exercises: PROC SUMMARY NWAY, PROC TRANSPOSE band count pivoting,
 *            final Gold-layer board reporting dataset.
 * ============================================================================ */

libname silver '/data/silver';
libname gold '/data/gold';

proc summary data=silver.customer_risk_scores nway;
    class region_name;
    var credit_limit total_spend risk_score;
    output out=work.region_metrics(drop=_type_)
        n(risk_score)=customer_count
        sum(credit_limit)=total_credit_exposure
        sum(total_spend)=total_spend
        mean(risk_score)=avg_risk_score;
run;

proc sql;
    create table work.band_counts as
    select region_name, risk_band, count(*) as band_cnt
    from silver.customer_risk_scores
    group by region_name, risk_band;
quit;

proc transpose data=work.band_counts out=work.band_wide(drop=_name_) suffix=_risk_customers;
    by region_name;
    id risk_band;
    var band_cnt;
run;

data gold.executive_risk_summary;
    merge work.region_metrics work.band_wide;
    by region_name;

    total_credit_exposure = round(total_credit_exposure, 0.01);
    total_spend = round(total_spend, 0.01);
    avg_risk_score = round(avg_risk_score, 0.01);
    high_risk_customers = coalesce(high_risk_customers, 0);
    medium_risk_customers = coalesce(medium_risk_customers, 0);
    low_risk_customers = coalesce(low_risk_customers, 0);

    keep region_name customer_count total_credit_exposure total_spend
         avg_risk_score high_risk_customers medium_risk_customers low_risk_customers;
run;
