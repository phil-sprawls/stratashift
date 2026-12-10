/* ============================================================================
 * Wave 2: Credit Risk Feature Engineering & Format Bucketing on HMEQ
 * Exercises: SAS missing comparison hazard (DEBTINC = . vs < 30),
 *            PROC FORMAT value ranges (ltv_band_fmt., dti_band_fmt.),
 *            combined LTV ratio and severe delinquency indicators.
 * ============================================================================ */

libname silver '/data/silver';
%include 'macros/hmeq_formats.sas';

data silver.hmeq_features;
    set silver.hmeq_clean;

    /* Combined Loan-to-Value (CLTV) */
    if value > 0 then cltv_ratio = round((loan + mortdue) / value, 4);
    else cltv_ratio = .;

    ltv_band = put(cltv_ratio, ltv_band_fmt.);
    dti_band = put(debtinc, dti_band_fmt.);

    /* Guard against SAS missing '.' < 0 comparison trap */
    severe_credit_event = (DEROG >= 2 or DELINQ >= 2);
    job_category = JOB;

    keep loan_id BAD job_category REASON loan mortdue value
         cltv_ratio ltv_band debtinc dti_band severe_credit_event
         debtinc_missing_flag;
run;
