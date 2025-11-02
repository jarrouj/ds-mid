import os
import json
from langchain_text_splitters import CharacterTextSplitter
from langchain_openai import OpenAIEmbeddings, OpenAI , ChatOpenAI
from langchain_community.vectorstores import FAISS
from dotenv import load_dotenv
from langchain_openai import ChatOpenAI
from langchain_core.messages import HumanMessage

load_dotenv()

def build_vector_store():
    with open("data/cleaned.json") as f:
        data = json.load(f)

    texts = [item["text"] for item in data]
    splitter = CharacterTextSplitter(chunk_size=500)
    chunks = splitter.split_text("\n".join(texts))

    embeddings = OpenAIEmbeddings()
    db = FAISS.from_texts(chunks, embeddings)
    db.save_local("data/vector_store")
    print("✅ Vector store built successfully")



def query_rag(prompt):
    embeddings = OpenAIEmbeddings()
    db = FAISS.load_local("data/vector_store", embeddings, allow_dangerous_deserialization=True)
    docs = db.similarity_search(prompt, k=3)
    context = " ".join([d.page_content for d in docs])

    llm = ChatOpenAI(model="gpt-3.5-turbo")  # chat model
    messages = [
        HumanMessage(content=f"Use this context to answer: {context}\nQuestion: {prompt}")
    ]
    response = llm.invoke(messages)
    return response.content


if __name__ == "__main__":
    build_vector_store()
