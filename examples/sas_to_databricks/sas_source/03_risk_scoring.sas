/* ============================================================================
 * Wave 2: Customer Risk Scoring Mart
 * Exercises: DATA step MERGE with IN=in_cust left-join retention,
 *            ARRAY / DO weighted factor calculation, %calc_delinquency_bucket,
 *            custom PUT(risk_score, risk_band.) format.
 * ============================================================================ */

libname silver '/data/silver';
%include 'macros/common_utils.sas';

data silver.customer_risk_scores;
    merge silver.customers_clean(in=in_cust)
          silver.tx_summary(in=in_tx);
    by customer_id;

    /* Preserve ALL customers including zero-transaction accounts */
    if in_cust;

    if not in_tx then do;
        total_spend = 0;
        chargeback_count = 0;
        tx_count = 0;
    end;

    if credit_limit > 0 then utilization_ratio = total_spend / credit_limit;
    else utilization_ratio = 0;

    array factors[4] _temporary_;
    array weights[4] _temporary_ (35.0 25.0 20.0 20.0);

    factors[1] = min(utilization_ratio, 1.5) / 1.5;
    factors[2] = min(days_past_due, 120) / 120.0;
    factors[3] = min(chargeback_count, 3) / 3.0;
    if tenure_months < 12 then factors[4] = 1.0;
    else if tenure_months < 36 then factors[4] = 0.4;
    else factors[4] = 0.1;

    raw_score = 0;
    do i = 1 to 4;
        raw_score + factors[i] * weights[i];
    end;

    risk_score = round(min(100.0, max(0.0, raw_score)), 0.01);
    utilization_ratio = round(utilization_ratio, 4);
    %calc_delinquency_bucket(dpd_col=days_past_due, out_col=delinquency_bucket);
    risk_band = put(risk_score, risk_band.);

    keep customer_id region_name credit_limit total_spend tx_count
         utilization_ratio delinquency_bucket risk_score risk_band;
run;
