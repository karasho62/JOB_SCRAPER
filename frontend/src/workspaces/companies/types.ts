import type { components } from '@/api/generated/schema';

export type CompanyProductDto = components['schemas']['CompanyProductSchema'];
export type CompanyIndustryNodeDto =
  components['schemas']['CompanyIndustryNodeSchema'];
export type CompanyIndustryTreeResponse =
  components['schemas']['CompanyIndustryTreeResponse'];
export type CompanyClassificationUpdateRequest =
  components['schemas']['CompanyClassificationUpdateSchema'];

export type EmployerKind = 'direct' | 'agency';
export type CompanyStatusFilter = 'all' | 'ready' | 'pending';
export type CountryFilter = 'all' | 'HK' | 'SG';
export type EmployerKindFilter = 'all' | EmployerKind;

export interface LinkedSourceCompany {
  id: string;
  company_id?: string | null;
  name: string;
  source_site?: string | null;
  country_code?: string | null;
  location?: string | null;
  website?: string | null;
  job_count?: number | null;
}

export interface RawCompanyRecord
  extends Omit<
    CompanyProductDto,
    | 'employer_kind'
    | 'countries'
    | 'grouped_sources'
    | 'job_count'
    | 'industry_override_by_operator'
    | 'employer_kind_override_by_operator'
    | 'linked_companies'
  > {
  canonical_employer_id?: string | null;
  canonical_employer_name?: string | null;
  employer_kind?: EmployerKind | string | null;
  source_site?: string | null;
  grouped_sources?: string[] | null;
  source_sites?: string[] | null;
  country_code?: string | null;
  country_codes?: string[] | null;
  countries?: string[] | null;
  job_count?: number | null;
  jobs_count?: number | null;
  active_job_count?: number | null;
  primary_industry_code?: string | null;
  primary_industry_label?: string | null;
  primary_industry_label_zh_hk?: string | null;
  industry_l1_code?: string | null;
  industry_l1_label?: string | null;
  industry_l2_code?: string | null;
  industry_l2_label?: string | null;
  industry_override_by_operator?: boolean | null;
  employer_kind_override_by_operator?: boolean | null;
  classification_overridden?: boolean | null;
  operator_override?: boolean | null;
  linked_companies?: LinkedSourceCompany[] | null;
  source_companies?: LinkedSourceCompany[] | null;
  evidence?: Record<string, unknown> | null;
  provenance?: Record<string, unknown> | null;
}

export interface CompaniesListResponse {
  items: RawCompanyRecord[];
  total: number;
  page: number;
  page_size: number;
  total_pages: number;
}

export interface CompanyIndustrySubSector {
  code: string;
  label: string;
  labelZh?: string;
}

export interface CompanyIndustryGroup {
  code: string;
  label: string;
  labelZh?: string;
  subSectors: CompanyIndustrySubSector[];
}

export interface CanonicalEmployerView {
  key: string;
  primaryCompanyId: string;
  canonicalEmployerId: string | null;
  name: string;
  employerKind: EmployerKind;
  industryL1Code: string | null;
  industryL1Label: string | null;
  industryL2Code: string | null;
  industryL2Label: string | null;
  primaryIndustryCode: string | null;
  rawIndustryText: string | null;
  industryOverrideByOperator: boolean;
  employerKindOverrideByOperator: boolean;
  aiDescription: string | null;
  aiDescriptionUpdatedAt: string | null;
  website: string | null;
  locations: string[];
  sourceSites: string[];
  countries: string[];
  jobCount: number | null;
  linkedCompanies: LinkedSourceCompany[];
  rawRecords: RawCompanyRecord[];
  createdAt: string;
  updatedAt: string;
}

export type CompanyEnrichmentRunSchemaDto =
  components['schemas']['CompanyEnrichmentRunSchema'];
export type CompanyEnrichmentRunEmptyDto =
  components['schemas']['CompanyEnrichmentRunEmptyResponse'];
export type CompanyEnrichmentResultDto =
  components['schemas']['CompanyEnrichmentResult'];

export interface CompanyEnrichmentRun
  extends Omit<CompanyEnrichmentRunSchemaDto, 'execution_mode'> {
  execution_mode?: CompanyEnrichmentRunSchemaDto['execution_mode'];
}

export interface CompanyEnrichmentStartResult
  extends Partial<CompanyEnrichmentRunSchemaDto> {
  status: string;
  run?: CompanyEnrichmentRun | null;
}

export type CompanyEnrichmentDescriptionResult = CompanyEnrichmentResultDto & {
  ai_description_updated_at?: string | null;
};

export interface CompanyClassificationPayload {
  employer_kind?: EmployerKind;
  primary_industry_code?: string | null;
}

export interface CompanyClassificationResponse {
  id?: string;
  canonical_employer_id?: string | null;
  canonical_employer_name?: string | null;
  employer_kind?: EmployerKind | string | null;
  primary_industry_code?: string | null;
  primary_industry_label?: string | null;
  primary_industry_label_zh_hk?: string | null;
  industry_l1_code?: string | null;
  industry_l1_label?: string | null;
  industry_l2_code?: string | null;
  industry_l2_label?: string | null;
  industry_override_by_operator?: boolean | null;
  employer_kind_override_by_operator?: boolean | null;
  grouped_sources?: string[] | null;
  countries?: string[] | null;
  job_count?: number | null;
  updated_at?: string | null;
}

export interface CompaniesDirectoryQueryParams {
  q: string;
  status: CompanyStatusFilter;
  employerKind: EmployerKindFilter;
  country: CountryFilter;
  industryL1: string;
  industryL2: string;
  page: number;
  pageSize: number;
}

export interface ApiErrorInfo {
  message: string;
  status: number | null;
  code: string | null;
  requestId: string | null;
}
