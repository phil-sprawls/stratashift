/* ============================================================================
 * Wave 1B: Transaction Aggregation with BY-Group RETAIN & FIRST./LAST.
 * Exercises: %INCLUDE, %standardize_id, PROC SORT, DATA step RETAIN,
 *            FIRST./LAST., SAS SUM() missing-value accumulation semantics.
 * ============================================================================ */

libname bronze '/data/bronze';
libname silver '/data/silver';
%include 'macros/common_utils.sas';

proc sql;
    create table work.tx_valid as
    select
        compress(upcase(strip(customer_id)), '', 'ka') as customer_id,
        tx_date,
        amount,
        upcase(strip(tx_type)) as tx_type
    from bronze.raw_transactions
    where upcase(strip(status)) ne 'REVERSED'
      and not missing(customer_id)
    order by customer_id, tx_date;
quit;

data silver.tx_summary;
    set work.tx_valid;
    by customer_id;

    retain tx_count total_spend max_single_tx chargeback_count last_tx_date;

    if first.customer_id then do;
        tx_count = 0;
        total_spend = 0;
        max_single_tx = 0;
        chargeback_count = 0;
        last_tx_date = '';
    end;

    tx_count + 1;
    /* SAS SUM() ignores missing '.' values rather than propagating NULL */
    total_spend = sum(total_spend, amount);
    if not missing(amount) and amount > max_single_tx then max_single_tx = amount;
    if tx_type = 'CHARGEBACK' then chargeback_count + 1;
    last_tx_date = tx_date;

    if last.customer_id then do;
        total_spend = round(total_spend, 0.01);
        avg_tx_amount = round(total_spend / tx_count, 0.01);
        max_single_tx = round(max_single_tx, 0.01);
        output;
    end;

    keep customer_id tx_count total_spend avg_tx_amount
         max_single_tx chargeback_count last_tx_date;
run;
