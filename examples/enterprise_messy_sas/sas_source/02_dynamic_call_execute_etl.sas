/* ============================================================================
 * Messy Enterprise Example #2: Dynamic Runtime Codegen (CALL EXECUTE)
 * ============================================================================ */

libname silver '/data/silver';

data _null_;
    set silver.priced_positions;
    call symputx('latest_prod', product_code);
    call execute('%nrstr(%process_product(' || strip(product_code) || '))');
run;
