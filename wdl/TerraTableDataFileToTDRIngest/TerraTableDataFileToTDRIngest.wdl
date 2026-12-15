version 1.0

workflow TerraTableDataFileToTDRIngest {
    input {
        Array[String] input_files
        String dataset_id
        Array[String] target_table_names
        Array[String]? primary_keys
        String? update_strategy
        String? records_to_ingest
        Boolean bulk_mode
        Boolean filter_existing_ids
        Boolean check_existing_ingested_files
        Boolean all_fields_non_required
        Int? max_retries
        Int? max_backoff_time
        Int? batch_size
        String? docker
        Boolean force_disparate_rows_to_string = true
        Boolean trunc_and_reload
        Boolean ignore_existing_schema_mismatch = false
        String? tdr_schema_json
        Int memory_gb = 4
    }

    String docker_image = select_first([docker, "us-central1-docker.pkg.dev/operations-portal-427515/ops-toolbox/ops_terra_utils_slim:latest"])

    # Size the disk from the input files (read from the GCS paths without localizing them) plus a 10% buffer, with a
    # 10 GB minimum. The files are downloaded and ingested one at a time, but summing them is a safe upper bound
    Array[File] input_files_for_size = input_files
    Int disk_size_gb = ceil(size(input_files_for_size, "GB") * 1.1) + 10

    call IngestTabularFileToDataset {
        input:
            disk_size_gb = disk_size_gb,
            memory_gb = memory_gb,
            input_files = input_files,
            dataset_id = dataset_id,
            target_table_names = target_table_names,
            primary_keys = primary_keys,
            update_strategy = update_strategy,
            records_to_ingest = records_to_ingest,
            bulk_mode = bulk_mode,
            max_retries = max_retries,
            max_backoff_time = max_backoff_time,
            docker_image = docker_image,
            filter_existing_ids = filter_existing_ids,
            batch_size = batch_size,
            check_existing_ingested_files = check_existing_ingested_files,
            all_fields_non_required = all_fields_non_required,
            force_disparate_rows_to_string = force_disparate_rows_to_string,
            trunc_and_reload = trunc_and_reload,
            ignore_existing_schema_mismatch = ignore_existing_schema_mismatch,
            tdr_schema_json = tdr_schema_json
    }
}

task IngestTabularFileToDataset {
    input {
        Array[String] input_files
        String dataset_id
        Array[String] target_table_names
        Array[String]? primary_keys
        String? update_strategy
        String? records_to_ingest
        Boolean bulk_mode
        Int? max_retries
        Int? max_backoff_time
        String docker_image
        Int disk_size_gb
        Int memory_gb
        Boolean filter_existing_ids
        Boolean check_existing_ingested_files
        Boolean all_fields_non_required
        Int? batch_size
        Boolean force_disparate_rows_to_string
        Boolean trunc_and_reload
        Boolean ignore_existing_schema_mismatch
        String? tdr_schema_json
    }

    command <<<
        python /etc/terra_utils/python/tabular_file_to_dataset_ingest.py \
        --input_files "~{sep="," input_files}" \
        --dataset_id ~{dataset_id} \
        --target_table_names "~{sep="," target_table_names}" \
        ~{if defined(primary_keys) then "--primary_keys '" else ""}~{sep="," primary_keys}~{if defined(primary_keys) then "'" else ""} \
        ~{"--update_strategy " + update_strategy} \
        ~{if bulk_mode then "--bulk_mode" else ""} \
        ~{"--max_retries " + max_retries} \
        ~{"--max_backoff_time " + max_backoff_time} \
        ~{"--records_to_ingest " + records_to_ingest} \
        ~{if filter_existing_ids then "--filter_existing_ids" else ""} \
        ~{if check_existing_ingested_files then "--check_existing_ingested_files" else ""} \
        ~{"--batch_size " + batch_size} \
        ~{if all_fields_non_required then "--all_fields_non_required" else ""} \
        ~{if force_disparate_rows_to_string then "--force_disparate_rows_to_string" else ""} \
        ~{if trunc_and_reload then "--trunc_and_reload" else ""} \
        ~{if ignore_existing_schema_mismatch then "--ignore_existing_schema_mismatch" else ""} \
        ~{"--tdr_schema_json " + tdr_schema_json}
    >>>

    runtime {
        docker: docker_image
        memory: "~{memory_gb} GB"
        disks: "local-disk ~{disk_size_gb} HDD"
    }
}
