/* ============================================================================
 * Public HMEQ Benchmark — Shared SAS Formats & Macros
 * Input schema: official sassoftware/sas-viya-dmml-pipelines data/hmeq.csv
 * Columns: BAD, LOAN, MORTDUE, VALUE, REASON, JOB, YOJ, DEROG, DELINQ,
 *          CLAGE, NINQ, CLNO, DEBTINC
 * ============================================================================ */

proc format;
    value ltv_band_fmt
        .          = 'UNKNOWN'
        low -< 0.60 = 'LOW_LTV'
        0.60 -< 0.85 = 'MODERATE_LTV'
        0.85 - high = 'HIGH_LTV';

    value dti_band_fmt
        .          = 'MISSING_DTI'
        low -< 30  = 'HEALTHY'
        30 -< 43   = 'ELEVATED'
        43 - high  = 'STRESSED';
run;

%macro impute_zero_if_missing(col=);
    if missing(&col.) then &col. = 0;
%mend impute_zero_if_missing;

%macro normalize_category(col=, fallback=UNKNOWN);
    &col. = upcase(strip(&col.));
    if missing(&col.) then &col. = "&fallback.";
%mend normalize_category;
