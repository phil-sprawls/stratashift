/* ============================================================================
 * Wave 1A: Ingest, Cleanse, and Deduplicate Raw Customer Master
 * Exercises: %INCLUDE, %standardize_id, PROC FORMAT ($region_fmt.),
 *            INTCK('MONTH'), SAS missing handling, PROC SORT NODUPKEY.
 * ============================================================================ */

libname bronze '/data/bronze';
libname silver '/data/silver';
%include 'macros/common_utils.sas';

data work.cust_stage;
    set bronze.raw_customers;
    %standardize_id(in_col=customer_id, out_col=clean_id);
    if missing(clean_id) then delete;

    customer_id = clean_id;
    customer_name = upcase(strip(customer_name));
    region_name = put(upcase(strip(region_code)), $region_fmt.);
    tenure_months = intck('MONTH', signup_date, &as_of_date.);

    if credit_limit = . then credit_limit = 0;
    credit_limit = round(credit_limit, 0.01);

    if days_past_due = . then days_past_due = 0;

    keep customer_id customer_name region_name signup_date
         tenure_months credit_limit days_past_due updated_at;
run;

/* Retain FIRST row per customer_id ordered by DESCENDING updated_at */
proc sort data=work.cust_stage out=silver.customers_clean(drop=updated_at) nodupkey;
    by customer_id descending updated_at;
run;
