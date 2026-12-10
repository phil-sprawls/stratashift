/* ============================================================================
 * Wave 1: Ingest, Assign Surrogate Keys, Cleanse & Impute Public HMEQ Data
 * Exercises: real 5,960-row HMEQ missing values (., blank strings),
 *            %normalize_category, %impute_zero_if_missing, DATA step flags.
 * ============================================================================ */

libname bronze '/data/bronze';
libname silver '/data/silver';
%include 'macros/hmeq_formats.sas';

data silver.hmeq_clean;
    set bronze.hmeq;
    loan_id = _N_;

    /* Capture missingness indicators BEFORE imputation (classic SAS risk modeling pattern) */
    debtinc_missing_flag = (missing(DEBTINC));
    derog_missing_flag = (missing(DEROG));

    %normalize_category(col=REASON, fallback=OTHER);
    %normalize_category(col=JOB, fallback=OTHER);

    %impute_zero_if_missing(col=MORTDUE);
    %impute_zero_if_missing(col=VALUE);
    %impute_zero_if_missing(col=YOJ);
    %impute_zero_if_missing(col=DEROG);
    %impute_zero_if_missing(col=DELINQ);
    %impute_zero_if_missing(col=NINQ);
    %impute_zero_if_missing(col=CLNO);

    if missing(CLAGE) then CLAGE = 0;

    loan = round(LOAN, 0.01);
    mortdue = round(MORTDUE, 0.01);
    value = round(VALUE, 0.01);
    clage = round(CLAGE, 2);
    if not missing(DEBTINC) then debtinc = round(DEBTINC, 4);

    keep loan_id BAD loan mortdue value REASON JOB YOJ DEROG DELINQ
         clage NINQ CLNO debtinc debtinc_missing_flag derog_missing_flag;
run;
