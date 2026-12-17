import { getSafeHttpUrl } from '@/lib/externalUrl';
import {
  FALLBACK_SOURCE_CATALOG,
  buildSourceLabelMap,
  formatSourceDisplayLabel,
  getSourceCountryCode,
} from '@/lib/sourceCatalog';
import type {
  ApiErrorInfo,
  CanonicalEmployerView,
  CompanyIndustryGroup,
  CompanyIndustrySubSector,
  CountryFilter,
  EmployerKind,
  EmployerKindFilter,
  LinkedSourceCompany,
  RawCompanyRecord,
} from './types';

export const SOURCE_SITE_LABELS: Record<string, string> = buildSourceLabelMap(
  FALLBACK_SOURCE_CATALOG,
  { includeNonSourceOrigins: true, useOriginLabel: true },
);

/**
 * Fallback curated 2-level bilingual Company Industry Taxonomy (18 L1 / 70 L2)
 * mirroring backend/app/data/company_industries.py (ADR-0012).
 * Used when GET /api/companies/industries has not yet resolved or is unavailable.
 */
export const DEFAULT_INDUSTRY_CATALOG: readonly CompanyIndustryGroup[] = [
  {
    code: 'technology_software',
    label: 'Technology & Software',
    labelZh: '科技與軟件',
    subSectors: [
      { code: 'tech_enterprise_saas', label: 'Enterprise Software & SaaS', labelZh: '企業軟件與 SaaS' },
      { code: 'tech_consumer_internet', label: 'Consumer Internet & Platforms', labelZh: '消費互聯網與平台' },
      { code: 'tech_cybersecurity', label: 'Cybersecurity & Information Security', labelZh: '網絡安全與資訊保安' },
      { code: 'tech_it_services', label: 'IT Services & System Integration', labelZh: '資訊科技服務與系統整合' },
      { code: 'tech_developer_tools', label: 'Developer Tools & Infrastructure', labelZh: '開發者工具與基礎設施' },
    ],
  },
  {
    code: 'ai_data_cloud',
    label: 'AI, Data & Cloud',
    labelZh: '人工智能、數據與雲端',
    subSectors: [
      { code: 'ai_generative_ml', label: 'Artificial Intelligence & Machine Learning', labelZh: '人工智能與機器學習' },
      { code: 'ai_data_analytics', label: 'Data Platforms & Analytics', labelZh: '數據平台與分析' },
      { code: 'ai_cloud_infrastructure', label: 'Cloud Computing & Data Centres', labelZh: '雲端運算與數據中心' },
      { code: 'ai_robotics_automation', label: 'Robotics & Autonomous Systems', labelZh: '機械人與自動化系統' },
    ],
  },
  {
    code: 'fintech_financial_services',
    label: 'FinTech & Financial Services',
    labelZh: '金融科技與金融服務',
    subSectors: [
      { code: 'fintech_payments', label: 'Digital Payments & Wallets', labelZh: '電子支付與錢包' },
      { code: 'fintech_wealth_insurtech', label: 'WealthTech & InsurTech', labelZh: '財富科技與保險科技' },
      { code: 'fintech_digital_assets', label: 'Digital Assets & Web3', labelZh: '數碼資產與 Web3' },
      { code: 'fintech_insurance', label: 'Insurance & Reinsurance', labelZh: '保險與再保險' },
      { code: 'fintech_lending_credit', label: 'Consumer Finance & Credit', labelZh: '消費金融與信貸' },
    ],
  },
  {
    code: 'banking_capital_markets',
    label: 'Banking & Capital Markets',
    labelZh: '銀行與資本市場',
    subSectors: [
      { code: 'banking_retail_commercial', label: 'Retail & Commercial Banking', labelZh: '零售及商業銀行' },
      { code: 'banking_investment_ib', label: 'Investment Banking & Advisory', labelZh: '投資銀行與顧問' },
      { code: 'banking_asset_management', label: 'Asset & Wealth Management', labelZh: '資產及財富管理' },
      { code: 'banking_hedge_pe_vc', label: 'Hedge Funds, Private Equity & VC', labelZh: '對沖基金、私募及創投' },
      { code: 'banking_exchanges_trading', label: 'Exchanges, Brokerage & Proprietary Trading', labelZh: '交易所、券商與自營交易' },
    ],
  },
  {
    code: 'ecommerce_retail_tech',
    label: 'E-Commerce & Retail Tech',
    labelZh: '電子商貿與零售科技',
    subSectors: [
      { code: 'ecom_marketplaces', label: 'E-Commerce Marketplaces', labelZh: '電商平台' },
      { code: 'ecom_omnichannel_retail', label: 'Omnichannel & Luxury Retail', labelZh: '全渠道及奢侈品零售' },
      { code: 'ecom_fmcg_consumer', label: 'FMCG & Consumer Brands', labelZh: '快速消費品與消費品牌' },
      { code: 'ecom_retail_tech', label: 'Retail Tech & Point-of-Sale', labelZh: '零售科技與銷售系統' },
    ],
  },
  {
    code: 'telecommunications',
    label: 'Telecommunications',
    labelZh: '電訊與通訊',
    subSectors: [
      { code: 'telecom_carriers', label: 'Telecom Operators & ISPs', labelZh: '電訊營運商與網絡服務' },
      { code: 'telecom_network_equipment', label: 'Networking & Telecom Equipment', labelZh: '網絡及通訊設備' },
      { code: 'telecom_satcom_iot', label: 'IoT & Connectivity Solutions', labelZh: '物聯網與連接方案' },
    ],
  },
  {
    code: 'consulting_professional_services',
    label: 'Consulting & Professional Services',
    labelZh: '顧問與專業服務',
    subSectors: [
      { code: 'prof_management_consulting', label: 'Management & Strategy Consulting', labelZh: '管理與策略顧問' },
      { code: 'prof_accounting_audit', label: 'Accounting, Audit & Tax', labelZh: '會計、審計與稅務' },
      { code: 'prof_legal_compliance', label: 'Legal, Risk & Compliance', labelZh: '法律、風險與合規' },
      { code: 'prof_marketing_pr', label: 'Marketing, PR & Creative Agencies', labelZh: '市場推廣、公關及創意代理' },
      { code: 'prof_engineering_design', label: 'Architecture, Engineering & Design', labelZh: '建築、工程與設計顧問' },
    ],
  },
  {
    code: 'recruitment_staffing',
    label: 'Recruitment & Staffing',
    labelZh: '招聘與人力資源顧問',
    subSectors: [
      { code: 'recruit_executive_search', label: 'Executive Search & Headhunting', labelZh: '高管獵頭與人才搜尋' },
      { code: 'recruit_contingency_agency', label: 'Specialist Recruitment Agencies', labelZh: '專業招聘顧問' },
      { code: 'recruit_staffing_outsourcing', label: 'Contract Staffing & Outsourcing', labelZh: '合約外判與派遣服務' },
      { code: 'recruit_hr_tech', label: 'HR Tech & Talent Platforms', labelZh: '人力資源科技與招聘平台' },
    ],
  },
  {
    code: 'healthcare_biotech',
    label: 'Healthcare & BioTech',
    labelZh: '醫療保健與生物科技',
    subSectors: [
      { code: 'health_hospitals_clinics', label: 'Hospitals, Clinics & Medical Services', labelZh: '醫院、診所及醫療服務' },
      { code: 'health_pharma_biotech', label: 'Pharmaceuticals & Biotechnology', labelZh: '製藥與生物科技' },
      { code: 'health_medtech_diagnostics', label: 'MedTech, Devices & Diagnostics', labelZh: '醫療科技、器械與診斷' },
      { code: 'health_digital_health', label: 'Digital Health & HealthTech', labelZh: '數碼醫療與健康科技' },
    ],
  },
  {
    code: 'property_real_estate',
    label: 'Property & Real Estate',
    labelZh: '地產與物業',
    subSectors: [
      { code: 'prop_developers', label: 'Property Developers & REITs', labelZh: '地產發展商與房託基金' },
      { code: 'prop_agency_management', label: 'Property Agency & Facilities Management', labelZh: '地產代理與物業設施管理' },
      { code: 'prop_construction_infra', label: 'Construction & Civil Infrastructure', labelZh: '建築與土木基建' },
      { code: 'prop_proptech', label: 'PropTech & Smart Buildings', labelZh: '地產科技與智能建築' },
    ],
  },
  {
    code: 'logistics_supply_chain',
    label: 'Logistics & Supply Chain',
    labelZh: '物流與供應鏈',
    subSectors: [
      { code: 'logi_freight_shipping', label: 'Maritime, Aviation & Freight Forwarding', labelZh: '航運、航空及貨運代理' },
      { code: 'logi_express_fulfillment', label: 'Express Delivery & Warehouse Fulfillment', labelZh: '速遞配送與倉儲履約' },
      { code: 'logi_supply_chain_tech', label: 'Supply Chain & Trade Tech', labelZh: '供應鏈與貿易科技' },
      { code: 'logi_public_transport', label: 'Public Transit & Mobility', labelZh: '公共交通與出行服務' },
    ],
  },
  {
    code: 'manufacturing_hardware',
    label: 'Manufacturing & Hardware',
    labelZh: '製造業與硬件',
    subSectors: [
      { code: 'mfg_semiconductors', label: 'Semiconductors & Electronics', labelZh: '半導體與電子元件' },
      { code: 'mfg_consumer_hardware', label: 'Consumer Electronics & Smart Devices', labelZh: '消費電子與智能硬件' },
      { code: 'mfg_industrial_precision', label: 'Industrial & Precision Manufacturing', labelZh: '工業與精密製造' },
      { code: 'mfg_apparel_sourcing', label: 'Apparel, Textiles & Global Sourcing', labelZh: '服裝、紡織與全球採購' },
    ],
  },
  {
    code: 'media_gaming_entertainment',
    label: 'Media, Gaming & Entertainment',
    labelZh: '媒體、遊戲與娛樂',
    subSectors: [
      { code: 'media_gaming_esports', label: 'Video Games & Interactive Entertainment', labelZh: '電子遊戲與互動娛樂' },
      { code: 'media_streaming_broadcast', label: 'Digital Media, Streaming & Broadcasting', labelZh: '數碼媒體、串流與廣播' },
      { code: 'media_publishing_events', label: 'Publishing, Sports & Live Events', labelZh: '出版、體育及大型活動' },
      { code: 'media_adtech', label: 'AdTech & Media Monetization', labelZh: '廣告科技與媒體變現' },
    ],
  },
  {
    code: 'hospitality_travel',
    label: 'Hospitality & Travel',
    labelZh: '酒店、餐飲與旅遊',
    subSectors: [
      { code: 'hosp_hotels_resorts', label: 'Hotels, Resorts & Integrated Entertainment', labelZh: '酒店、度假村及綜合娛樂' },
      { code: 'hosp_fnb_catering', label: 'Food & Beverage Chains', labelZh: '餐飲集團與食品服務' },
      { code: 'hosp_travel_aviation', label: 'TravelTech, Airlines & Tourism', labelZh: '旅遊科技、航空與觀光' },
    ],
  },
  {
    code: 'education_edtech',
    label: 'Education & EdTech',
    labelZh: '教育與教育科技',
    subSectors: [
      { code: 'edu_higher_research', label: 'Universities & Research Institutes', labelZh: '高等院校與研究機構' },
      { code: 'edu_k12_schools', label: 'International & K-12 Schools', labelZh: '國際及中小學教育' },
      { code: 'edu_edtech_training', label: 'EdTech & Professional Training', labelZh: '教育科技與專業培訓' },
    ],
  },
  {
    code: 'energy_sustainability',
    label: 'Energy & Sustainability',
    labelZh: '能源與可持續發展',
    subSectors: [
      { code: 'energy_utilities_power', label: 'Utilities, Power & Gas', labelZh: '公用事業、電力與燃氣' },
      { code: 'energy_renewables_cleantech', label: 'CleanTech, Renewables & ESG', labelZh: '潔淨科技、再生能源與 ESG' },
      { code: 'energy_commodities_oil', label: 'Energy Trading & Commodities', labelZh: '能源貿易與大宗商品' },
    ],
  },
  {
    code: 'public_sector_ngo',
    label: 'Public Sector & NGO',
    labelZh: '公營機構與非牟利組織',
    subSectors: [
      { code: 'public_government_statutory', label: 'Government & Statutory Bodies', labelZh: '政府部門與法定機構' },
      { code: 'public_regulators_associations', label: 'Regulators & Industry Associations', labelZh: '監管機構與行業協會' },
      { code: 'public_ngo_social', label: 'NGOs, Charities & Social Enterprises', labelZh: '非政府組織、慈善及社企' },
    ],
  },
  {
    code: 'conglomerates_other',
    label: 'Conglomerates & Other',
    labelZh: '綜合企業與其他',
    subSectors: [
      { code: 'other_diversified_conglomerates', label: 'Diversified Conglomerates & Holdings', labelZh: '多元化綜合企業與控股集團' },
      { code: 'other_trading_import_export', label: 'General Trading & Import/Export', labelZh: '一般貿易與進出口' },
      { code: 'other_unclassified', label: 'Other Business Services', labelZh: '其他商業服務' },
    ],
  },
];

function asRecord(value: unknown): Record<string, unknown> | null {
  return value && typeof value === 'object' && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : null;
}

function readString(value: unknown): string | null {
  if (typeof value !== 'string') return null;
  const trimmed = value.trim();
  return trimmed ? trimmed : null;
}

function readNumber(value: unknown): number | null {
  if (typeof value === 'number' && Number.isFinite(value)) return value;
  if (typeof value === 'string' && value.trim() !== '') {
    const parsed = Number(value);
    return Number.isFinite(parsed) ? parsed : null;
  }
  return null;
}

export function normalizeIndustryCatalog(payload: unknown): CompanyIndustryGroup[] {
  const root = asRecord(payload);
  const rawList = Array.isArray(payload)
    ? payload
    : Array.isArray(root?.items)
      ? root.items
      : Array.isArray(root?.industries)
        ? root.industries
        : Array.isArray(root?.sectors)
          ? root.sectors
          : null;

  if (!rawList || rawList.length === 0) {
    return [...DEFAULT_INDUSTRY_CATALOG];
  }

  const readEnglishLabel = (rec: Record<string, unknown>): string | null =>
    readString(rec.name_en) ?? readString(rec.label) ?? readString(rec.name);

  const readZhLabel = (rec: Record<string, unknown>): string | undefined =>
    readString(rec.name_zh_hk) ?? readString(rec.label_zh) ?? undefined;

  // Case 1: Nested L1 groups with children / sub_sectors / subSectors
  const hasNested = rawList.some((entry) => {
    const rec = asRecord(entry);
    return Boolean(
      rec &&
        (Array.isArray(rec.children) ||
          Array.isArray(rec.sub_sectors) ||
          Array.isArray(rec.subSectors)),
    );
  });

  if (hasNested) {
    const groupsWithOrder: Array<{ sortOrder: number; group: CompanyIndustryGroup }> = [];
    for (let idx = 0; idx < rawList.length; idx += 1) {
      const rec = asRecord(rawList[idx]);
      if (!rec) continue;
      const code = readString(rec.code);
      const label = readEnglishLabel(rec);
      if (!code || !label) continue;
      const rawChildren = Array.isArray(rec.children)
        ? rec.children
        : Array.isArray(rec.sub_sectors)
          ? rec.sub_sectors
          : Array.isArray(rec.subSectors)
            ? rec.subSectors
            : [];
      const subWithOrder: Array<{ sortOrder: number; sub: CompanyIndustrySubSector }> = [];
      for (let cIdx = 0; cIdx < rawChildren.length; cIdx += 1) {
        const childRec = asRecord(rawChildren[cIdx]);
        if (!childRec) continue;
        const childCode = readString(childRec.code);
        const childLabel = readEnglishLabel(childRec);
        if (childCode && childLabel) {
          subWithOrder.push({
            sortOrder: readNumber(childRec.sort_order) ?? cIdx,
            sub: {
              code: childCode,
              label: childLabel,
              labelZh: readZhLabel(childRec),
            },
          });
        }
      }
      subWithOrder.sort((a, b) => a.sortOrder - b.sortOrder);
      groupsWithOrder.push({
        sortOrder: readNumber(rec.sort_order) ?? idx,
        group: {
          code,
          label,
          labelZh: readZhLabel(rec),
          subSectors: subWithOrder.map((entry) => entry.sub),
        },
      });
    }
    groupsWithOrder.sort((a, b) => a.sortOrder - b.sortOrder);
    return groupsWithOrder.length > 0
      ? groupsWithOrder.map((entry) => entry.group)
      : [...DEFAULT_INDUSTRY_CATALOG];
  }

  // Case 2: Flat list of level-1 and level-2 nodes with parent_code
  const groupMap = new Map<string, { sortOrder: number; group: CompanyIndustryGroup }>();
  const pendingChildren: Array<{
    parentCode: string;
    sortOrder: number;
    sub: CompanyIndustrySubSector;
  }> = [];

  for (let idx = 0; idx < rawList.length; idx += 1) {
    const rec = asRecord(rawList[idx]);
    if (!rec) continue;
    const code = readString(rec.code);
    const label = readEnglishLabel(rec);
    if (!code || !label) continue;
    const level = readNumber(rec.level);
    const parentCode = readString(rec.parent_code) ?? readString(rec.parentCode);
    const sortOrder = readNumber(rec.sort_order) ?? idx;

    if (level === 2 || parentCode) {
      if (parentCode) {
        pendingChildren.push({
          parentCode,
          sortOrder,
          sub: {
            code,
            label,
            labelZh: readZhLabel(rec),
          },
        });
      }
    } else {
      groupMap.set(code, {
        sortOrder,
        group: {
          code,
          label,
          labelZh: readZhLabel(rec),
          subSectors: [],
        },
      });
    }
  }

  pendingChildren.sort((a, b) => a.sortOrder - b.sortOrder);
  for (const child of pendingChildren) {
    const parent = groupMap.get(child.parentCode);
    if (parent) {
      parent.group.subSectors.push(child.sub);
    }
  }

  const normalized = Array.from(groupMap.values())
    .sort((a, b) => a.sortOrder - b.sortOrder)
    .map((entry) => entry.group);
  return normalized.length > 0 ? normalized : [...DEFAULT_INDUSTRY_CATALOG];
}

export interface ResolvedIndustry {
  l1Code: string | null;
  l1Label: string | null;
  l2Code: string | null;
  l2Label: string | null;
  primaryIndustryCode: string | null;
  rawIndustryText: string | null;
}

export function findIndustryByCode(
  catalog: readonly CompanyIndustryGroup[],
  code: string | null | undefined,
): {
  l1Code: string;
  l1Label: string;
  l2Code: string | null;
  l2Label: string | null;
} | null {
  const normalized = readString(code);
  if (!normalized) return null;

  for (const group of catalog) {
    if (group.code === normalized) {
      return {
        l1Code: group.code,
        l1Label: group.label,
        l2Code: null,
        l2Label: null,
      };
    }
    for (const sub of group.subSectors) {
      if (sub.code === normalized) {
        return {
          l1Code: group.code,
          l1Label: group.label,
          l2Code: sub.code,
          l2Label: sub.label,
        };
      }
    }
  }
  return null;
}

export function resolveIndustry(
  catalog: readonly CompanyIndustryGroup[],
  input: {
    primaryCode?: string | null;
    l1Code?: string | null;
    l2Code?: string | null;
    l1Label?: string | null;
    l2Label?: string | null;
    primaryLabel?: string | null;
    fallbackText?: string | null;
  },
): ResolvedIndustry {
  const l2Match =
    findIndustryByCode(catalog, input.l2Code) ??
    findIndustryByCode(catalog, input.primaryCode);
  const l1Match =
    findIndustryByCode(catalog, input.l1Code) ??
    (l2Match
      ? {
          l1Code: l2Match.l1Code,
          l1Label: l2Match.l1Label,
          l2Code: null,
          l2Label: null,
        }
      : null);

  const l1Code = readString(input.l1Code) ?? l2Match?.l1Code ?? l1Match?.l1Code ?? null;
  const l2Code =
    readString(input.l2Code) ??
    (l2Match?.l2Code ? l2Match.l2Code : null);
  const l1Label =
    readString(input.l1Label) ??
    l2Match?.l1Label ??
    l1Match?.l1Label ??
    null;
  const l2Label =
    readString(input.l2Label) ??
    l2Match?.l2Label ??
    null;
  const primaryIndustryCode =
    readString(input.primaryCode) ?? l2Code ?? l1Code ?? null;
  const rawIndustryText =
    readString(input.primaryLabel) ?? readString(input.fallbackText) ?? null;

  return {
    l1Code,
    l1Label,
    l2Code,
    l2Label,
    primaryIndustryCode,
    rawIndustryText,
  };
}

export function formatIndustryDisplay(
  employer: Pick<
    CanonicalEmployerView,
    'industryL1Label' | 'industryL2Label' | 'rawIndustryText'
  >,
): string | null {
  if (employer.industryL1Label && employer.industryL2Label) {
    return `${employer.industryL1Label} › ${employer.industryL2Label}`;
  }
  if (employer.industryL1Label) return employer.industryL1Label;
  if (employer.industryL2Label) return employer.industryL2Label;
  if (employer.rawIndustryText) return employer.rawIndustryText;
  return null;
}

export function formatSourceSiteLabel(site: string): string {
  return formatSourceDisplayLabel(site, FALLBACK_SOURCE_CATALOG, {
    useOriginLabel: true,
  });
}

export function normalizeEmployerKind(value: string | null | undefined): EmployerKind {
  return String(value ?? '').trim().toLowerCase() === 'agency' ? 'agency' : 'direct';
}

export function inferSourceSite(record: {
  source_site?: string | null;
  company_id?: string | null;
}): string | null {
  const explicit = readString(record.source_site)?.toLowerCase();
  if (explicit) return explicit;

  const compatId = readString(record.company_id);
  if (!compatId) return null;

  const colonIdx = compatId.indexOf(':');
  if (colonIdx > 0) {
    return compatId.slice(0, colonIdx).toLowerCase();
  }
  if (/^\d+$/.test(compatId)) {
    return 'jobsdb';
  }
  return null;
}

export function inferCountryCode(input: {
  country_code?: string | null;
  source_site?: string | null;
  location?: string | null;
}): string | null {
  const explicit = readString(input.country_code)?.toUpperCase();
  if (explicit) return explicit;

  const site = readString(input.source_site)?.toLowerCase();
  if (site && site !== 'linkedin') {
    const catalogCountry = getSourceCountryCode(site);
    if (catalogCountry) return catalogCountry;
  }

  const loc = readString(input.location)?.toLowerCase() ?? '';
  if (loc.includes('singapore')) return 'SG';
  if (loc.includes('hong kong')) return 'HK';
  return null;
}

function readJobCount(record: RawCompanyRecord): number | null {
  const direct =
    readNumber(record.job_count) ??
    readNumber(record.jobs_count) ??
    readNumber(record.active_job_count);
  if (direct !== null) return Math.max(0, Math.trunc(direct));
  return null;
}

function dedupeStrings(values: Array<string | null | undefined>): string[] {
  const seen = new Set<string>();
  const result: string[] = [];
  for (const val of values) {
    const cleaned = readString(val);
    if (!cleaned) continue;
    const key = cleaned.toLowerCase();
    if (!seen.has(key)) {
      seen.add(key);
      result.push(cleaned);
    }
  }
  return result;
}

export function normalizeCanonicalEmployers(
  items: readonly RawCompanyRecord[],
  catalog: readonly CompanyIndustryGroup[],
): CanonicalEmployerView[] {
  const groupOrder: string[] = [];
  const grouped = new Map<string, RawCompanyRecord[]>();

  for (const record of items) {
    const canonicalId = readString(record.canonical_employer_id);
    const groupKey = canonicalId ? `canonical:${canonicalId}` : `company:${record.id}`;
    const existing = grouped.get(groupKey);
    if (existing) {
      existing.push(record);
    } else {
      groupOrder.push(groupKey);
      grouped.set(groupKey, [record]);
    }
  }

  return groupOrder.map((groupKey) => {
    const records = grouped.get(groupKey)!;
    const primary = records[0];
    const canonicalEmployerId = readString(primary.canonical_employer_id);
    const name =
      records.map((r) => readString(r.canonical_employer_name)).find(Boolean) ??
      primary.name;

    const overriddenRecord = records.find(
      (r) =>
        Boolean(r.industry_override_by_operator) ||
        Boolean(r.classification_overridden) ||
        Boolean(r.operator_override),
    );
    const classificationSource =
      overriddenRecord ??
      records.find(
        (r) =>
          Boolean(readString(r.primary_industry_code)) ||
          Boolean(readString(r.industry_l2_code)) ||
          Boolean(readString(r.industry_l1_code)) ||
          Boolean(readString(r.industry)),
      ) ??
      primary;

    const resolvedIndustry = resolveIndustry(catalog, {
      primaryCode: classificationSource.primary_industry_code,
      l1Code: classificationSource.industry_l1_code,
      l2Code: classificationSource.industry_l2_code,
      l1Label: classificationSource.industry_l1_label,
      l2Label: classificationSource.industry_l2_label,
      primaryLabel: classificationSource.primary_industry_label,
      fallbackText: classificationSource.industry,
    });

    const employerKindOverriddenRecord = records.find((r) =>
      Boolean(r.employer_kind_override_by_operator),
    );
    const employerKind: EmployerKind = employerKindOverriddenRecord
      ? normalizeEmployerKind(employerKindOverriddenRecord.employer_kind)
      : records.some((r) => normalizeEmployerKind(r.employer_kind) === 'agency')
        ? 'agency'
        : 'direct';

    const industryOverrideByOperator = Boolean(overriddenRecord);
    const employerKindOverrideByOperator = Boolean(employerKindOverriddenRecord);

    const linkedById = new Map<string, LinkedSourceCompany>();
    const rawSources: Array<string | null | undefined> = [];
    const rawCountries: Array<string | null | undefined> = [];
    const rawLocations: Array<string | null | undefined> = [];

    for (const record of records) {
      if (Array.isArray(record.grouped_sources)) {
        rawSources.push(...record.grouped_sources.map((s) => s.toLowerCase()));
      }
      if (Array.isArray(record.source_sites)) {
        rawSources.push(...record.source_sites.map((s) => s.toLowerCase()));
      }
      if (Array.isArray(record.country_codes)) {
        rawCountries.push(...record.country_codes.map((c) => c.toUpperCase()));
      }
      if (Array.isArray(record.countries)) {
        rawCountries.push(...record.countries.map((c) => c.toUpperCase()));
      }

      const nestedLinks =
        record.linked_companies ?? record.source_companies ?? null;
      if (Array.isArray(nestedLinks) && nestedLinks.length > 0) {
        for (const link of nestedLinks) {
          const site = inferSourceSite(link);
          const country = inferCountryCode({
            country_code: link.country_code,
            source_site: site,
            location: link.location,
          });
          if (site) rawSources.push(site);
          if (country) rawCountries.push(country);
          if (link.location) rawLocations.push(link.location);
          const linkKey = link.id || link.company_id || `${site ?? 'src'}:${link.name}`;
          if (!linkedById.has(linkKey)) {
            linkedById.set(linkKey, {
              ...link,
              source_site: site,
              country_code: country,
            });
          }
        }
      } else {
        const site = inferSourceSite(record);
        const country = inferCountryCode({
          country_code: record.country_code,
          source_site: site,
          location: record.location,
        });
        if (site) rawSources.push(site);
        if (country) rawCountries.push(country);
        if (record.location) rawLocations.push(record.location);
        if (!linkedById.has(record.id)) {
          linkedById.set(record.id, {
            id: record.id,
            company_id: record.company_id,
            name: record.name,
            source_site: site,
            country_code: country,
            location: record.location,
            website: record.website,
            job_count: readJobCount(record),
          });
        }
      }
    }

    // Compute aggregate job count safely without double-counting pre-grouped responses
    let jobCount: number | null = null;
    if (records.length === 1) {
      const topLevelCount = readJobCount(primary);
      if (topLevelCount !== null) {
        jobCount = topLevelCount;
      } else {
        const linkedCounts = Array.from(linkedById.values())
          .map((item) => readNumber(item.job_count))
          .filter((n): n is number => n !== null);
        if (linkedCounts.length > 0) {
          jobCount = linkedCounts.reduce((sum, n) => sum + n, 0);
        }
      }
    } else {
      const counts = records
        .map((r) => readJobCount(r))
        .filter((n): n is number => n !== null);
      if (counts.length > 0) {
        jobCount = canonicalEmployerId
          ? Math.max(...counts)
          : counts.reduce((sum, n) => sum + n, 0);
      }
    }

    const descriptionRecord =
      records.find((r) => Boolean(readString(r.ai_description))) ?? primary;
    const websiteRecord =
      records.find((r) => Boolean(readString(r.website))) ?? primary;

    return {
      key: canonicalEmployerId ?? primary.id,
      primaryCompanyId: primary.id,
      canonicalEmployerId,
      name,
      employerKind,
      industryL1Code: resolvedIndustry.l1Code,
      industryL1Label: resolvedIndustry.l1Label,
      industryL2Code: resolvedIndustry.l2Code,
      industryL2Label: resolvedIndustry.l2Label,
      primaryIndustryCode: resolvedIndustry.primaryIndustryCode,
      rawIndustryText: resolvedIndustry.rawIndustryText,
      industryOverrideByOperator,
      employerKindOverrideByOperator,
      aiDescription: readString(descriptionRecord.ai_description),
      aiDescriptionUpdatedAt: readString(
        descriptionRecord.ai_description_updated_at,
      ),
      website: readString(websiteRecord.website),
      locations: dedupeStrings(rawLocations),
      sourceSites: dedupeStrings(rawSources).map((s) => s.toLowerCase()),
      countries: dedupeStrings(rawCountries).map((c) => c.toUpperCase()),
      jobCount,
      linkedCompanies: Array.from(linkedById.values()),
      rawRecords: records,
      createdAt: primary.created_at,
      updatedAt: primary.updated_at,
    };
  });
}

export function filterCanonicalEmployers(
  employers: readonly CanonicalEmployerView[],
  filters: {
    employerKind: EmployerKindFilter;
    country: CountryFilter;
    industryL1: string;
    industryL2: string;
  },
): CanonicalEmployerView[] {
  return employers.filter((employer) => {
    if (
      filters.employerKind !== 'all' &&
      employer.employerKind !== filters.employerKind
    ) {
      return false;
    }

    if (
      filters.country !== 'all' &&
      !employer.countries.includes(filters.country)
    ) {
      return false;
    }

    if (filters.industryL2) {
      const matchesL2 =
        employer.industryL2Code === filters.industryL2 ||
        employer.primaryIndustryCode === filters.industryL2;
      if (!matchesL2) return false;
    } else if (filters.industryL1) {
      const matchesL1 =
        employer.industryL1Code === filters.industryL1 ||
        employer.primaryIndustryCode === filters.industryL1 ||
        (employer.primaryIndustryCode?.startsWith(`${filters.industryL1}.`) ??
          false);
      if (!matchesL1) return false;
    }

    return true;
  });
}

export function extractErrorInfo(error: unknown): ApiErrorInfo {
  if (!error) {
    return {
      message: 'An unexpected error occurred.',
      status: null,
      code: null,
      requestId: null,
    };
  }

  const rec = asRecord(error);
  const message =
    (error instanceof Error && readString(error.message)) ||
    readString(rec?.message) ||
    'Request failed. Please try again.';
  const status = readNumber(rec?.status);
  const code = readString(rec?.code);
  const requestId =
    readString(rec?.requestId) ?? readString(rec?.request_id) ?? null;

  return { message, status, code, requestId };
}

export function safeExternalUrl(raw: string | null | undefined): string | null {
  const trimmed = readString(raw);
  if (!trimmed) return null;
  // Company websites can also be bare domains.
  const bare = /^[\w.-]+\.[a-z]{2,}(?::\d+)?(?:[/?#]|$)/i.test(trimmed);
  return getSafeHttpUrl(bare ? 'https://' + trimmed : trimmed);
}
