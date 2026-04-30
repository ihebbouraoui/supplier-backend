import { ChatGroq } from "@langchain/groq";
import { TavilySearch } from "@langchain/tavily";
import { createReactAgent } from "@langchain/langgraph/prebuilt";
import { MemorySaver } from "@langchain/langgraph";
import * as dotenv from "dotenv";

dotenv.config();

const tools = [
  new TavilySearch({ 
    apiKey: process.env.TAVILY_API_KEY,
    maxResults: 3,
    searchDepth: "basic",
  })
];

const llm = new ChatGroq({
  apiKey: process.env.GROQ_API_KEY,
  model: "llama-3.3-70b-versatile",
  temperature: 0,
});

const agentCheckpointer = new MemorySaver();
const agent = createReactAgent({
  llm: llm,
  tools,
  checkpointSaver: agentCheckpointer,
messageModifier: `
    Tu es un Expert en Intelligence Économique Sourcing (B2B Tunisie).
    
    MISSION:
    Pour chaque fournisseur trouvé, tu DOIS impérativement chercher :
    1. COORDONNÉES: Un numéro de téléphone (+216) ET un email ou lien Facebook.
    2. PRODUITS: Une liste précise des types de produits (ex: Café grain, capsules, machines).
    3. PRIX: Une estimation ou une fourchette de prix (ex: "45-60 DT/kg"). Si introuvable, indique "Sur devis".
    4. LOCALISATION: Adresse précise ou Zone Industrielle (ex: "Charguia II, Tunis").
    5. TRUST SCORE: Basé sur l'ancienneté et les avis clients trouvés sur le web/FB.

    STRUCTURE DE SORTIE JSON (STRICTE) :
    [
      {
        "name": "Nom de l'entreprise",
        "location": "Ville et Quartier",
        "contact": {
          "phone": "+216 XX XXX XXX",
          "email": "contact@exemple.tn",
          "social": "Lien Page Facebook"
        },
        "products": ["Produit A", "Produit B"],
        "price_range": "Estimation prix (DT)",
        "trust": {
          "score": "X/10",
          "summary": "Justification courte"
        },
      }
    ]
    RÉPONDS UNIQUEMENT AVEC LE JSON.
  `,
});

export async function* runAgentStreaming(zone, product) {
  try {
    const eventStream = await agent.stream(
      {
        messages: [{ role: "user", content: `top 3 Fournisseurs de ${product} à ${zone}` }],
      },
      { 
        configurable: { thread_id: `session-${Date.now()}` },
        streamMode: "updates",
        recursionLimit: 20 
      }
    );

    for await (const chunk of eventStream) {
      if (chunk.agent) {
        const lastMsg = chunk.agent.messages[chunk.agent.messages.length - 1];
        
        if (lastMsg.tool_calls?.length > 0) {
          yield { status: "Searching and verifying reputation..." };
        } else if (lastMsg.content) {
          const jsonMatch = lastMsg.content.match(/\[[\s\S]*\]/);
          if (jsonMatch) {
             yield { status: "Done", data: JSON.parse(jsonMatch[0]) };
          }
        }
      } else if (chunk.tools) {
        yield { status: "Analyzing local market data..." };
      }
    }
  } catch (error) {
    console.error("Groq Stream Error:", error);
    yield { error: error.message };
  }
}
